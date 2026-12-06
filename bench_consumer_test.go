package pando

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sort"
	"testing"
)

// Consumer-shaped corpora: the three real consumers' key/value shapes
// and operation traces, composed over the public engine surface:
//   - mindns docs/storage-design.md (reversed-label keys, the query
//     resolution trace);
//   - protodb docs/specs/engine-interface.md + mvcc.md (version-suffixed
//     keys, newest-first reads, the raft apply-batch write shape; the
//     suffix stores the inverted HLC so plain byte order yields
//     newest-first on a forward seek);
//   - ocifs docs/specs/store.md (7 bookkeeping trees — refs, layeridx,
//     mounts, uppers, localimages, ops, gc — under CrossProcess
//     coordination with multi-layer View assembly, UpdateContext root
//     publication, and GC mark + DeleteRange + CompactStep).

// --- mindns corpus -----------------------------------------------------
//
// Key form (storage-design.md): reversed_labels | 0x00 | class(2) |
// type(2) — labels TLD-first with 0xFF separators, numeric type codes.
// Fixed seeds throughout and bounded probe sets (4096 query
// descriptors over the corpus) make these warm-cache floors — the
// numbers price the engine's steady serving path, not cold starts.

func dnsTypeCode(rtype string) uint16 {
	switch rtype {
	case "A":
		return 1
	case "NS":
		return 2
	case "CNAME":
		return 5
	case "SOA":
		return 6
	case "MX":
		return 15
	case "TXT":
		return 16
	case "AAAA":
		return 28
	case "DNAME":
		return 39
	case "RRSIG":
		return 46
	default:
		panic("unknown dns rtype: " + rtype)
	}
}

type dnsRecSpec struct {
	rtype  string
	size   int
	weight int
}

// dnsRecTypes carries the per-host record mix with realistic value
// sizes; query-selection weights match grove's harness (values are
// written for every type per host — the weights shape the QUERY mix,
// not the stored sizes).
func dnsRecTypes() [6]dnsRecSpec {
	return [6]dnsRecSpec{
		{"A", 4, 40},
		{"AAAA", 16, 25},
		{"MX", 20, 5},
		{"TXT", 200, 10},
		{"CNAME", 30, 15},
		{"RRSIG", 500, 5},
	}
}

func dnsPickType(rng *rand.Rand) string {
	recTypes := dnsRecTypes()
	total := 0
	for _, r := range recTypes {
		total += r.weight
	}
	n := rng.IntN(total)
	for _, r := range recTypes {
		if n < r.weight {
			return r.rtype
		}
		n -= r.weight
	}
	return "A"
}

func dnsZoneLabels() [2]string {
	return [2]string{"com", "example"}
}

// dnsNameKey encodes reversed labels: each label followed by 0xFF.
func dnsNameKey(labels []string) []byte {
	var b []byte
	for _, l := range labels {
		b = append(b, l...)
		b = append(b, 0xff)
	}
	return b
}

// dnsRecordKey is name | 0x00 | class IN | type.
func dnsRecordKey(name []byte, rtype string) []byte {
	k := append([]byte(nil), name...)
	k = append(k, 0, 0, 1)
	code := dnsTypeCode(rtype)
	return append(k, byte(code>>8), byte(code))
}

// dnsHostLabels is host i's parent-first label list under the zone
// (flat hosts through DKIM-deep), so ancestor derivation is prefix
// truncation.
func dnsHostLabels(hostIdx int) []string {
	switch hostIdx % 6 {
	case 0:
		return []string{fmt.Sprintf("host%07d", hostIdx)}
	case 1:
		return []string{fmt.Sprintf("srv%07d", hostIdx)}
	case 2:
		return []string{fmt.Sprintf("mail%07d", hostIdx)}
	case 3:
		return []string{"cdn", fmt.Sprintf("web%07d", hostIdx)}
	case 4:
		return []string{"prod", "k8s", fmt.Sprintf("node%07d", hostIdx)}
	default:
		return []string{"mail", "_domainkey", fmt.Sprintf("_dmarc%07d", hostIdx)}
	}
}

// dnsZoneDB loads one zone of nHosts (apex SOA/NS plus every record
// type per host) through the bulk loader — the AXFR-receive install
// shape.
func dnsZoneDB(b *testing.B, nHosts int) (*DB, string) {
	b.Helper()
	dir := benchDir(b)
	db, err := openOrCreate(dir+"/dns.pando", Options{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	const zone = "com.example."
	if err := db.Update(func(tx *Tx) error {
		tr, err := tx.CreateTree(zone, TreeConfig{})
		if err != nil {
			return err
		}
		type kv struct{ k, v []byte }
		zl := dnsZoneLabels()
		recTypes := dnsRecTypes()
		apex := dnsNameKey(zl[:])
		pairs := []kv{
			{dnsRecordKey(apex, "SOA"), make([]byte, 60)},
			{dnsRecordKey(apex, "NS"), make([]byte, 40)},
		}
		for h := 0; h < nHosts; h++ {
			name := dnsNameKey(append(append([]string(nil), zl[:]...), dnsHostLabels(h)...))
			for _, rt := range recTypes {
				v := make([]byte, rt.size)
				for i := range v {
					v[i] = byte(h + i)
				}
				pairs = append(pairs, kv{dnsRecordKey(name, rt.rtype), v})
			}
		}
		sort.Slice(pairs, func(i, j int) bool { return bytes.Compare(pairs[i].k, pairs[j].k) < 0 })
		i := 0
		return tr.Load(func() ([]byte, []byte, bool, error) {
			if i >= len(pairs) {
				return nil, nil, false, nil
			}
			p := pairs[i]
			i++
			return p.k, p.v, true, nil
		})
	}); err != nil {
		b.Fatal(err)
	}
	return db, zone
}

// dnsQuery is one precomputed query descriptor: every key the
// resolution trace touches, built outside the timed loop.
type dnsQuery struct {
	direct    []byte
	existence []byte
	ancestors [][]byte
	wildcards [][]byte
	miss      bool
	dnssec    bool
}

func dnsBuildQueries(rng *rand.Rand, nHosts, n int) []dnsQuery {
	zl := dnsZoneLabels()
	qs := make([]dnsQuery, n)
	for i := range qs {
		hostIdx := rng.IntN(nHosts)
		q := &qs[i]
		q.miss = rng.IntN(10) == 0
		q.dnssec = rng.IntN(10) < 3
		if q.miss {
			hostIdx = nHosts + rng.IntN(nHosts) // nonexistent host
		}
		labels := append(append([]string(nil), zl[:]...), dnsHostLabels(hostIdx)...)
		name := dnsNameKey(labels)
		q.direct = dnsRecordKey(name, dnsPickType(rng))
		q.existence = append(append([]byte(nil), name...), 0)
		// Ancestor walk: every ancestor of qname from the apex down
		// (exclusive of qname itself), two checks each.
		for l := len(zl); l < len(labels); l++ {
			anc := dnsNameKey(labels[:l])
			q.ancestors = append(q.ancestors, dnsRecordKey(anc, "NS"), dnsRecordKey(anc, "DNAME"))
		}
		if q.miss {
			// Wildcard walk on NXDOMAIN: *.parent, walking up to the apex.
			for l := len(labels) - 1; l >= len(zl); l-- {
				wc := dnsNameKey(append(append([]string(nil), labels[:l]...), "*"))
				q.wildcards = append(q.wildcards, dnsRecordKey(wc, "A"))
			}
		}
	}
	return qs
}

// BenchmarkDNS: the mindns operation set on its corpus.
//   - query: the FULL resolution trace per op (storage-design.md
//     §Query Resolution): the ancestor walk's delegation/DNAME checks
//     per ancestor, the direct lookup, the miss path's existence check
//     and wildcard walk, and the DNSSEC fraction's adjacent-name
//     cursor steps — all inside one snapshot, the per-query pin shape.
//   - get: the weighted point lookup alone (the cache-hit floor).
//   - axfr: the full-zone forward scan (zone transfer serve).
//
//gofresh:pure
func BenchmarkDNS(b *testing.B) {
	const nHosts = 20000
	b.Run("query", func(b *testing.B) {
		db, zone := dnsZoneDB(b, nHosts)
		qs := dnsBuildQueries(rand.New(rand.NewPCG(7, 9)), nHosts, 4096)
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			q := &qs[i&4095]
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree(zone)
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for _, ak := range q.ancestors {
					c.SeekGE(ak)
				}
				_, ok, err := tr.Get(q.direct)
				if err != nil {
					return err
				}
				if !ok {
					c.SeekGE(q.existence)
					for _, wk := range q.wildcards {
						if _, _, err := tr.Get(wk); err != nil {
							return err
						}
					}
				}
				if q.dnssec {
					if c.SeekLT(q.existence) {
						c.Next()
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("get", func(b *testing.B) {
		db, zone := dnsZoneDB(b, nHosts)
		rng := rand.New(rand.NewPCG(7, 9))
		zl := dnsZoneLabels()
		keys := make([][]byte, 4096)
		for i := range keys {
			hostIdx := rng.IntN(nHosts)
			labels := append(append([]string(nil), zl[:]...), dnsHostLabels(hostIdx)...)
			keys[i] = dnsRecordKey(dnsNameKey(labels), dnsPickType(rng))
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree(zone)
				if err != nil {
					return err
				}
				_, ok, err := tr.Get(keys[i&4095])
				if !ok && err == nil {
					return fmt.Errorf("corpus key missing")
				}
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("axfr", func(b *testing.B) {
		db, zone := dnsZoneDB(b, nHosts)
		b.ReportAllocs()
		b.ResetTimer()
		var entries int
		for b.Loop() {
			entries = 0
			if err := db.View(func(tx *Tx) error {
				tr, err := tx.Tree(zone)
				if err != nil {
					return err
				}
				c := tr.Cursor()
				for ok := c.First(); ok; ok = c.Next() {
					if _, err := c.Value(); err != nil {
						return err
					}
					entries++
				}
				return c.Err()
			}); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(entries), "entries")
	})
}

// --- protodb corpus ----------------------------------------------------

// pdbKey is K ∥ 0x00 ∥ inverted-HLC(12): the version suffix stores
// the bitwise complement so plain byte order reads newest-first on a
// forward seek (protodb's pando adapter shape; its Pebble adapter
// gets the same order from a reversed suffix comparer instead).
// The pando-adapter key form is K ∥ bare 12-byte inverted HLC
// (complemented wall, complemented logical): under the engine's
// declared per-tree suffix width, protodb's 0x00-sentinel +
// 0x0d-length framing is Pebble-specific dead structure and drops
// (its substrate audit's own finding — the framing exists solely so
// Pebble's Split can recover the suffix boundary from key bytes).
// A bare prefix sorts before any suffixed key, so SeekGE(K) lands on
// K's newest version with no separator byte.
func pdbKey(buf []byte, logical uint32, hlc uint64) []byte {
	const hexDigits = "0123456789abcdef"
	buf = append(buf[:0], "acct/"...)
	var h8 [8]byte
	for i := 7; i >= 0; i-- {
		h8[i] = hexDigits[logical&0xf]
		logical >>= 4
	}
	buf = append(buf, h8[:]...)
	buf = append(buf, "/doc"...)
	var s [12]byte
	binary.BigEndian.PutUint64(s[:8], ^hlc)
	binary.BigEndian.PutUint32(s[8:], ^uint32(0))
	return append(buf, s[:]...)
}

type pdbConfig struct {
	name string
	cfg  TreeConfig
}

// pdbConfigs is the flush-policy matrix the defaults determination
// measures: the plain tree against the buffered variants.
func pdbConfigs() [4]pdbConfig {
	return [4]pdbConfig{
		{"plain", TreeConfig{SuffixWidth: 12}},
		{"buffered", TreeConfig{SuffixWidth: 12, Branch: BranchBuffered}},
		{"buffered-fence", TreeConfig{SuffixWidth: 12, Branch: BranchBuffered, BufferFence: true}},
		{"buffered-sidecar", TreeConfig{SuffixWidth: 12, Branch: BranchBuffered, SidecarDepth: 1, BufferFence: true}},
	}
}

// BenchmarkProtodbApply: the raft apply-batch write shape — one
// Update per committed batch, each writing entries new versions of
// scattered logical keys with a serialized-message payload. Reports
// per-entry cost; the flush-policy matrix is the per-tree defaults
// determination for write-heavy MVCC keyspaces.
//
//gofresh:pure
func BenchmarkProtodbApply(b *testing.B) {
	const entriesPerBatch = 32
	const keySpace = 100000
	for _, mode := range []struct {
		name     string
		anchored bool
	}{
		// Every-commit sync prices standalone durability; anchored is
		// the raft-upstream shape (the raft log is the WAL, the engine
		// checkpoints on its own cadence) and exposes the apply cost
		// the fsync otherwise masks.
		{"sync", false},
		{"anchored", true},
	} {
		for _, pc := range pdbConfigs() {
			b.Run(mode.name+"/"+pc.name, func(b *testing.B) {
				dir := benchDir(b)
				db, err := openOrCreate(dir+"/pdb.pando", Options{Anchored: mode.anchored})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { db.Close() })
				// A fixed seeded base keeps per-op tree depth stable:
				// without it the tree's size scales with b.N, coupling
				// a config's speed to the tree it is then measured on.
				if err := db.Update(func(tx *Tx) error {
					tr, err := tx.CreateTree("kv", pc.cfg)
					if err != nil {
						return err
					}
					seedRng := rand.New(rand.NewPCG(41, 43))
					seedPayload := make([]byte, 220)
					var kb []byte
					h := uint64(1) << 39
					for i := 0; i < 200000; i++ {
						h++
						kb = pdbKey(kb, seedRng.Uint32N(keySpace), h)
						if err := tr.Put(kb, seedPayload); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
				rng := rand.New(rand.NewPCG(11, 13))
				const probeMask = (1 << 16) - 1
				logicalIDs := make([]uint32, probeMask+1)
				for i := range logicalIDs {
					logicalIDs[i] = rng.Uint32N(keySpace)
				}
				payload := make([]byte, 220)
				for i := range payload {
					payload[i] = byte(i)
				}
				hlc := uint64(1) << 40
				probeIdx := 0
				var keyBuf [32]byte
				iters := 0
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					if err := db.Update(func(tx *Tx) error {
						tr, err := tx.Tree("kv")
						if err != nil {
							return err
						}
						for e := 0; e < entriesPerBatch; e++ {
							hlc++
							id := logicalIDs[probeIdx&probeMask]
							probeIdx++
							k := pdbKey(keyBuf[:0], id, hlc)
							if err := tr.Put(k, payload); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
					iters++
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, iters)*entriesPerBatch), "ns/entry")
			})
		}
	}
}

// BenchmarkProtodbRead: the newest-version point read — a forward
// SeekGE on the logical-key prefix lands on the newest version
// (inverted-HLC suffix), mvcc.md's single-visit read. Measured over a
// version-churned tree in the same flush-policy matrix (buffered
// lookups pay the message-run probe; the fence variant prices its
// discount).
//
//gofresh:pure
func BenchmarkProtodbRead(b *testing.B) {
	const keySpace = 20000
	const versions = 6
	for _, pc := range pdbConfigs() {
		b.Run(pc.name, func(b *testing.B) {
			dir := benchDir(b)
			db, err := openOrCreate(dir+"/pdbr.pando", Options{})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { db.Close() })
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.CreateTree("kv", pc.cfg)
				if err != nil {
					return err
				}
				payload := make([]byte, 220)
				hlc := uint64(1) << 40
				var keyBuf []byte
				rng := rand.New(rand.NewPCG(3, 5))
				for v := 0; v < versions; v++ {
					for k := 0; k < keySpace; k++ {
						hlc++
						keyBuf = pdbKey(keyBuf, rng.Uint32N(keySpace), hlc)
						if err := tr.Put(keyBuf, payload); err != nil {
							return err
						}
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			rng := rand.New(rand.NewPCG(17, 19))
			probes := make([][]byte, 4096)
			for i := range probes {
				probes[i] = fmt.Appendf(nil, "acct/%08x/doc", rng.Uint32N(keySpace))
			}
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					c := tr.Cursor()
					if c.SeekGE(probes[i&4095]) {
						_, err = c.Value()
					}
					return err
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkProtodbReverse: the WithReverse scan shape — one SeekLT
// then a descending run of Prev steps per op, over the same
// version-churned matrix as BenchmarkProtodbRead. The buffered
// backward step is the merge cursor's incremental in-leaf form; this bench
// prices it against the plain tree.
//
//gofresh:pure
func BenchmarkProtodbReverse(b *testing.B) {
	const keySpace = 20000
	const versions = 6
	const steps = 16
	for _, pc := range pdbConfigs() {
		b.Run(pc.name, func(b *testing.B) {
			dir := benchDir(b)
			db, err := openOrCreate(dir+"/pdbv.pando", Options{})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { db.Close() })
			if err := db.Update(func(tx *Tx) error {
				tr, err := tx.CreateTree("kv", pc.cfg)
				if err != nil {
					return err
				}
				payload := make([]byte, 220)
				hlc := uint64(1) << 40
				var keyBuf []byte
				rng := rand.New(rand.NewPCG(3, 5))
				for v := 0; v < versions; v++ {
					for k := 0; k < keySpace; k++ {
						hlc++
						keyBuf = pdbKey(keyBuf, rng.Uint32N(keySpace), hlc)
						if err := tr.Put(keyBuf, payload); err != nil {
							return err
						}
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			rng := rand.New(rand.NewPCG(23, 29))
			probes := make([][]byte, 512)
			for i := range probes {
				p := fmt.Appendf(nil, "acct/%08x/doc", rng.Uint32N(keySpace))
				// 0xff x 12 is the complement of hlc==0, which no stored
				// version carries: strictly above the whole version run.
				// (A single 0xff would sort BELOW it — the complemented
				// suffixes themselves begin 0xff 0xff.)
				probes[i] = append(p, bytes.Repeat([]byte{0xff}, 12)...)
			}
			b.ResetTimer()
			b.ReportAllocs()
			total := 0
			for i := 0; b.Loop(); i++ {
				if err := db.View(func(tx *Tx) error {
					tr, err := tx.Tree("kv")
					if err != nil {
						return err
					}
					c := tr.Cursor()
					n := 0
					for ok := c.SeekLT(probes[i&511]); ok && n < steps; ok = c.Prev() {
						if _, err := c.Value(); err != nil {
							return err
						}
						n++
					}
					total += n
					return c.Err()
				}); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if total > 0 {
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(total), "ns/step")
			}
		})
	}
}

// --- ocifs bookkeeping corpus ------------------------------------------
//
// Workload family 3 from docs/specs/overview.md: 7 named trees matching
// ocifs's bookkeeping schema (refs, layeridx, mounts, uppers, localimages,
// ops, gc) opened under CrossProcess coordination:
//   - mount-assemble-view: single DB.View reading a tag from refs, a mount
//     record from mounts, and 12 layer-index offsets from layeridx;
//   - publish-root-update: DB.UpdateContext checking gc's condemned prefix
//     and atomically updating refs + ops + localimages;
//   - gc-sweep-and-compact: root-set scan across refs/mounts/uppers/ops,
//     condemned batch DeleteRange in gc + layeridx, and cadenced CompactStep.
//
//gofresh:pure
func BenchmarkOCIFSBookkeeping(b *testing.B) {
	const nImages = 128
	const layersPerImg = 12
	dir := benchDir(b)
	path := filepath.Join(dir, "bookkeeping.pando")
	cpOpt := Options{
		CrossProcess: &CrossProcessOptions{MaxReaders: 64},
	}

	treeNames := [7]string{"refs", "layeridx", "mounts", "uppers", "localimages", "ops", "gc"}
	refKeys := make([][]byte, nImages)
	mountKeys := make([][]byte, nImages)
	imgKeys := make([][]byte, nImages)
	opKeys := make([][]byte, nImages)
	condemnedLo := make([][]byte, nImages)
	condemnedHi := make([][]byte, nImages)
	layerKeys := make([][layersPerImg][]byte, nImages)

	for i := 0; i < nImages; i++ {
		refKeys[i] = fmt.Appendf(nil, "ghcr.io/org/app:tag-%04d", i)
		mountKeys[i] = fmt.Appendf(nil, "mnt-%08x", uint32(i*2654435761))
		imgKeys[i] = fmt.Appendf(nil, "sha256:%064x", i+1)
		opKeys[i] = fmt.Appendf(nil, "op-%08d", i)
		condemnedLo[i] = fmt.Appendf(nil, "c/blob/%04d/", i)
		condemnedHi[i] = fmt.Appendf(nil, "c/blob/%04d/~", i)
		for l := 0; l < layersPerImg; l++ {
			layerKeys[i][l] = fmt.Appendf(nil, "sha256:%064x", i*layersPerImg+l+1)
		}
	}

	refVal := bytes.Repeat([]byte{'D'}, 71)
	mountVal := bytes.Repeat([]byte{'M'}, 192)
	layerVal := bytes.Repeat([]byte{'L'}, 96)
	imgVal := bytes.Repeat([]byte{'I'}, 256)

	db, err := OpenOrCreate(path, cpOpt, func(tx *Tx) error {
		for _, tn := range treeNames {
			if _, err := tx.CreateTree(tn, TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated}); err != nil {
				return err
			}
		}
		refsT, _ := tx.Tree("refs")
		mountsT, _ := tx.Tree("mounts")
		layerT, _ := tx.Tree("layeridx")
		localT, _ := tx.Tree("localimages")
		for i := 0; i < nImages; i++ {
			if err := refsT.Put(refKeys[i], refVal); err != nil {
				return err
			}
			if err := mountsT.Put(mountKeys[i], mountVal); err != nil {
				return err
			}
			if err := localT.Put(imgKeys[i], imgVal); err != nil {
				return err
			}
			for l := 0; l < layersPerImg; l++ {
				if err := layerT.Put(layerKeys[i][l], layerVal); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	if err := db.View(func(tx *Tx) error {
		for _, tn := range treeNames {
			if _, err := tx.Tree(tn); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}

	b.Run("mount-assemble-view", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			idx := i & (nImages - 1)
			if err := db.View(func(tx *Tx) error {
				refsT, err := tx.Tree("refs")
				if err != nil {
					return err
				}
				if _, ok, err := refsT.Get(refKeys[idx]); err != nil || !ok {
					return fmt.Errorf("ref get: (%v, %v)", ok, err)
				}
				mountsT, err := tx.Tree("mounts")
				if err != nil {
					return err
				}
				if _, ok, err := mountsT.Get(mountKeys[idx]); err != nil || !ok {
					return fmt.Errorf("mount get: (%v, %v)", ok, err)
				}
				layerT, err := tx.Tree("layeridx")
				if err != nil {
					return err
				}
				for l := 0; l < layersPerImg; l++ {
					if _, ok, err := layerT.Get(layerKeys[idx][l]); err != nil || !ok {
						return fmt.Errorf("layer %d get: (%v, %v)", l, ok, err)
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("publish-root-update", func(b *testing.B) {
		bg := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			idx := i & (nImages - 1)
			if err := db.UpdateContext(bg, func(tx *Tx) error {
				gcT, err := tx.Tree("gc")
				if err != nil {
					return err
				}
				c := gcT.Cursor()
				if c.SeekGE(condemnedLo[idx]) && bytes.Compare(c.Key(), condemnedHi[idx]) < 0 {
					return fmt.Errorf("unexpected condemned digest")
				}
				if err := c.Err(); err != nil {
					return err
				}
				refsT, err := tx.Tree("refs")
				if err != nil {
					return err
				}
				if err := refsT.Put(refKeys[idx], refVal); err != nil {
					return err
				}
				localT, err := tx.Tree("localimages")
				if err != nil {
					return err
				}
				if err := localT.Put(imgKeys[idx], imgVal); err != nil {
					return err
				}
				opsT, err := tx.Tree("ops")
				if err != nil {
					return err
				}
				_, err = opsT.Delete(opKeys[idx])
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("gc-sweep-and-compact", func(b *testing.B) {
		bg := context.Background()
		var cKeyBuf [32]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			idx := i & (nImages - 1)
			if err := db.UpdateContext(bg, func(tx *Tx) error {
				for _, rootTree := range [3]string{"refs", "mounts", "uppers"} {
					tr, err := tx.Tree(rootTree)
					if err != nil {
						return err
					}
					cur := tr.Cursor()
					for ok := cur.First(); ok; ok = cur.Next() {
						if _, verr := cur.Value(); verr != nil {
							return verr
						}
					}
					if err := cur.Err(); err != nil {
						return err
					}
				}
				gcT, err := tx.Tree("gc")
				if err != nil {
					return err
				}
				for j := 0; j < 8; j++ {
					ck := append(cKeyBuf[:0], condemnedLo[idx]...)
					ck = appendBenchDec(ck, uint64(j), 2)
					if err := gcT.Put(ck, []byte{1}); err != nil {
						return err
					}
				}
				return gcT.DeleteRange(condemnedLo[idx], condemnedHi[idx])
			}); err != nil {
				b.Fatal(err)
			}
			if _, err := db.compactStep(32, true, false); err != nil {
				b.Fatal(err)
			}
		}
	})
}
