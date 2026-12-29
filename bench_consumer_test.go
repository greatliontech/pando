package pando

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"sort"
	"testing"
)

// Workload-shaped corpora: three canonical workload families composed over the
// public engine surface:
//   - Authoritative DNS (reversed-label keys, full query resolution trace, and
//     NSEC3 strict-predecessor owner-hash probes);
//   - Versioned MVCC storage (12-byte and 13-byte version-suffixed keys,
//     newest-first and suffix-filtered reads, NextLogical version skipping,
//     batched write-apply shape, and mixed primary + secondary-index commits;
//     the suffix stores a bitwise-inverted HLC so plain byte order yields
//     newest-first on a forward seek);
//   - Multi-process local state bookkeeping (7 named trees — refs, layeridx,
//     mounts, uppers, localimages, ops, gc — under CrossProcess coordination
//     with multi-tree View assembly, Update publication, and GC root scan +
//     condemned staging/DeleteRange in gc + compactStep).

// --- DNS corpus --------------------------------------------------------
//
// Key form: reversed_labels | 0x00 | class(2) | type(2) — labels TLD-first
// with 0xFF separators and numeric type codes. Fixed seeds throughout and
// bounded probe sets (4096 query descriptors over the corpus) measure warm
// steady-state serving paths rather than cold starts.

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
	if err := db.Update(context.Background(), func(tx *Tx) error {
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

// BenchmarkDNS exercises an authoritative DNS workload on the reversed-label corpus:
//   - query: full query-resolution trace per op (ancestor delegation/DNAME checks,
//     direct lookup, miss existence check and wildcard walk, and DNSSEC adjacent-name
//     cursor steps) inside one snapshot;
//   - get: weighted point lookup alone (cache-hit floor);
//   - axfr: full-zone forward scan (zone transfer serve).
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

// --- MVCC corpus -------------------------------------------------------

// pdbKey encodes logical_key || inverted-HLC(12): storing the bitwise
// complement of the 12-byte hybrid logical clock (complemented wall,
// complemented logical) makes plain byte order yield newest-first on a
// forward seek. Because the tree declares SuffixWidth: 12, no extra
// sentinel or length framing is needed: a bare logical prefix sorts before
// any suffixed key, so SeekGE(prefix) lands on the newest version directly.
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

// BenchmarkMVCCApply exercises the batched MVCC apply write shape — one
// Update per committed batch, each writing new versions of scattered logical
// keys with a serialized-message payload across plain and buffered trees.
//
//gofresh:pure
func BenchmarkMVCCApply(b *testing.B) {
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
				if err := db.Update(context.Background(), func(tx *Tx) error {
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
					if err := db.Update(context.Background(), func(tx *Tx) error {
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

// BenchmarkMVCCRead measures newest-version point reads — a forward SeekGE on
// the logical-key prefix landing on the newest inverted-HLC version across
// plain and buffered flush policies.
//
//gofresh:pure
func BenchmarkMVCCRead(b *testing.B) {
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
			if err := db.Update(context.Background(), func(tx *Tx) error {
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

// BenchmarkMVCCReverse measures reverse cursor scans — one SeekLT followed by
// a descending run of Prev steps per op over the same version-churned matrix
// as BenchmarkMVCCRead.
//
//gofresh:pure
func BenchmarkMVCCReverse(b *testing.B) {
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
			if err := db.Update(context.Background(), func(tx *Tx) error {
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

// --- multi-tree bookkeeping corpus -------------------------------------
//
// Workload family 3 from docs/specs/overview.md: 7 named bookkeeping trees
// (refs, layeridx, mounts, uppers, localimages, ops, gc) opened under
// CrossProcess coordination:
//   - mount-assemble-view: single DB.View reading a tag from refs, a mount
//     record from mounts, and 12 layer-index offsets from layeridx;
//   - publish-root-update: DB.Update checking gc's condemned prefix and
//     atomically updating refs + localimages and deleting the completed op in ops;
//   - gc-sweep-and-compact: root-set scan across refs/mounts/uppers, staging 8
//     condemned entries and batch DeleteRange in gc within DB.Update, followed
//     by compactStep on each iteration.
//
//gofresh:pure
func BenchmarkMultiTreeBookkeeping(b *testing.B) {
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
			if err := db.Update(bg, func(tx *Tx) error {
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
			if err := db.Update(bg, func(tx *Tx) error {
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
			if _, err := db.compactStep(context.Background(), 32, true, false); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// --- model-verified consumer harnesses ---------------------------------

// traceRow holds one independent reference key-value pair derived directly from
// workload inputs (never by scanning the database under test).
type traceRow struct{ k, v []byte }
type traceRows []traceRow

func (r traceRows) sort() {
	slices.SortFunc(r, func(a, b traceRow) int { return bytes.Compare(a.k, b.k) })
}

func (r traceRows) lower(k []byte) int {
	return sort.Search(len(r), func(i int) bool { return bytes.Compare(r[i].k, k) >= 0 })
}

func (r traceRows) position(c *Cursor, ok bool, i int) error {
	if err := c.Err(); err != nil {
		return err
	}
	if ok != (0 <= i && i < len(r)) || c.Valid() != ok || (!ok && c.Key() != nil) {
		return fmt.Errorf("cursor at %d/%d: moved=%v valid=%v key=%x", i, len(r), ok, c.Valid(), c.Key())
	}
	if ok {
		v, err := c.Value()
		if err != nil {
			return err
		}
		if !bytes.Equal(c.Key(), r[i].k) || !bytes.Equal(v, r[i].v) {
			return fmt.Errorf("entry %d: got %x=%x, want %x=%x", i, c.Key(), v, r[i].k, r[i].v)
		}
	}
	return nil
}

func (r traceRows) seekGE(c *Cursor, k []byte) error {
	ok := c.SeekGE(k)
	if r != nil {
		return r.position(c, ok, r.lower(k))
	}
	if !ok {
		return c.Err()
	}
	return nil
}

func (r traceRows) get(k, v []byte, ok bool) error {
	i := r.lower(k)
	found := i < len(r) && bytes.Equal(r[i].k, k)
	if found != ok || (found && !bytes.Equal(v, r[i].v)) || (!found && v != nil) {
		return fmt.Errorf("get %x: got (%x, %v), want found=%v at %d", k, v, ok, found, i)
	}
	return nil
}

func (r traceRows) check(db *DB, name string) error {
	return db.View(func(tx *Tx) error {
		tr, err := tx.Tree(name)
		if err != nil {
			return err
		}
		c := tr.Cursor()
		ok := c.First()
		for i := range r {
			if err := r.position(c, ok, i); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			ok = c.Next()
		}
		return r.position(c, ok, len(r))
	})
}

// traceStore opens an in-memory store for unit tests and a real filesystem
// store for benchmarks unless Options.Memory is explicitly requested.
func traceStore(t testing.TB, opt Options) *DB {
	t.Helper()
	var path string
	if b, ok := t.(*testing.B); ok && !opt.Memory {
		path = filepath.Join(benchDir(b), "trace.pando")
	} else {
		opt.Memory = true
	}
	db, err := Create(path, opt, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func traceLiveUnits(t testing.TB, db *DB, before, after Stats, batches int) int {
	t.Helper()
	if after.Commits-before.Commits != uint64(batches) {
		t.Fatalf("got %d commits, want %d", after.Commits-before.Commits, batches)
	}
	scrub, err := db.Scrub(context.Background())
	if err != nil || scrub.Runs != 0 {
		t.Fatalf("expected clean inline trees, got %+v, err=%v", scrub, err)
	}
	return scrub.Units
}

func reportTraceWrites(b *testing.B, db *DB, before, after Stats, beforeTrees, afterTrees TreeStats, batches int, trees ...string) {
	b.Helper()
	live := traceLiveUnits(b, db, before, after, batches)
	n := float64(batches)
	b.ReportMetric(float64(after.WrittenBytes-before.WrittenBytes)/n, "written-B/batch")
	b.ReportMetric(float64(after.ReusedUnits-before.ReusedUnits)/n, "reused-units/batch")
	for _, name := range trees {
		b.ReportMetric(float64(afterTrees.TreeUnits[name]-beforeTrees.TreeUnits[name])/n, name+"-units/batch")
	}
	b.ReportMetric(float64(after.RegistryUnits-before.RegistryUnits)/n, "registry-units/batch")
	b.ReportMetric(float64(after.RPLUnits-before.RPLUnits)/n, "rpl-units/batch")
	b.ReportMetric(float64(live), "live-node-units")
	b.ReportMetric(float64(after.FrontierUnits), "frontier-units")
}

// install bulk-loads r into name, optionally staging changes modified keys in a
// second commit so buffered trees serve genuine pending messages before reads.
func (r traceRows) install(t testing.TB, db *DB, name string, cfg TreeConfig, changes int) {
	t.Helper()
	load := r
	var pending traceRows
	if changes > 0 {
		load = slices.Clone(r)
		for i := range changes {
			j := i * len(r) / changes
			pending = append(pending, r[j])
			load[j].v = bytes.Clone(r[j].v)
			load[j].v[0] ^= 0xff
		}
	}
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree(name, cfg)
		if err != nil {
			return err
		}
		want := normalizeModelCfg(cfg)
		if got := tr.Config(); got != want {
			return fmt.Errorf("%s: configured %+v, got %+v", name, want, got)
		}
		i := 0
		return tr.Load(func() ([]byte, []byte, bool, error) {
			if i == len(load) {
				return nil, nil, false, nil
			}
			p := load[i]
			i++
			return p.k, p.v, true, nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	before := db.TreeStats().TreeUnitKinds[name]
	if cfg.Branch == BranchBuffered && (before.Bulk < 2 || before.Bulk != before.Total()) {
		t.Fatalf("%s: expected only bulk pages, got %+v", name, before)
	}
	if changes != 0 {
		if err := db.Update(context.Background(), func(tx *Tx) error {
			tr, err := tx.Tree(name)
			if err != nil {
				return err
			}
			for _, p := range pending {
				if err := tr.Put(p.k, p.v); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		after := db.TreeStats().TreeUnitKinds[name]
		if cfg.Branch == BranchBuffered && (after.Leaf != before.Leaf || after.Branch <= before.Branch) {
			t.Fatalf("%s: pending writes not established: %+v -> %+v", name, before, after)
		}
	}
	if err := r.check(db, name); err != nil {
		t.Fatal(err)
	}
}

const dnsZone = "com.example."

func dnsZoneTrace(t testing.TB, nHosts int) (*DB, traceRows) {
	t.Helper()
	db := traceStore(t, Options{})
	zl := dnsZoneLabels()
	apex := dnsNameKey(zl[:])
	pairs := traceRows{
		{dnsRecordKey(apex, "SOA"), make([]byte, 60)},
		{dnsRecordKey(apex, "NS"), make([]byte, 40)},
	}
	for h := range nHosts {
		name := dnsNameKey(append(append([]string(nil), zl[:]...), dnsHostLabels(h)...))
		for _, rt := range dnsRecTypes() {
			v := make([]byte, rt.size)
			for i := range v {
				v[i] = byte(h + i)
			}
			pairs = append(pairs, traceRow{dnsRecordKey(name, rt.rtype), v})
		}
	}
	pairs.sort()
	pairs.install(t, db, dnsZone, TreeConfig{}, 0)
	return db, pairs
}

func (q *dnsQuery) resolve(db *DB, want traceRows) error {
	return db.View(func(tx *Tx) error {
		tr, err := tx.Tree(dnsZone)
		if err != nil {
			return err
		}
		c := tr.Cursor()
		for _, k := range q.ancestors {
			if err := want.seekGE(c, k); err != nil {
				return err
			}
		}
		v, ok, err := tr.Get(q.direct)
		if err != nil {
			return err
		}
		if ok == q.miss {
			return fmt.Errorf("direct %x: found=%v, miss=%v", q.direct, ok, q.miss)
		}
		if want != nil {
			if err := want.get(q.direct, v, ok); err != nil {
				return err
			}
		}
		if !ok {
			if err := want.seekGE(c, q.existence); err != nil {
				return err
			}
			for _, k := range q.wildcards {
				v, found, err := tr.Get(k)
				if err != nil || found {
					return fmt.Errorf("wildcard %x: found=%v err=%v", k, found, err)
				}
				if want != nil {
					if err := want.get(k, v, found); err != nil {
						return err
					}
				}
			}
		}
		if q.dnssec {
			prev := c.SeekLT(q.existence)
			if want != nil {
				if err := want.position(c, prev, want.lower(q.existence)-1); err != nil {
					return err
				}
			}
			if prev {
				next := c.Next()
				if want != nil {
					return want.position(c, next, want.lower(q.existence))
				}
			}
		}
		return c.Err()
	})
}

func dnsPointKeys(t testing.TB, db *DB, want traceRows, nHosts int) [][]byte {
	t.Helper()
	rng := rand.New(rand.NewPCG(7, 9))
	zl := dnsZoneLabels()
	keys := make([][]byte, 4096)
	for i := range keys {
		hostIdx := rng.IntN(nHosts)
		labels := append(append([]string(nil), zl[:]...), dnsHostLabels(hostIdx)...)
		keys[i] = dnsRecordKey(dnsNameKey(labels), dnsPickType(rng))
	}
	if err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree(dnsZone)
		if err != nil {
			return err
		}
		for _, k := range keys {
			v, ok, err := tr.Get(k)
			if err != nil {
				return err
			}
			if err := want.get(k, v, ok); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return keys
}

func traceHash(rng *rand.Rand) []byte {
	k := make([]byte, 20)
	binary.BigEndian.PutUint64(k, rng.Uint64())
	binary.BigEndian.PutUint64(k[8:], rng.Uint64())
	binary.BigEndian.PutUint32(k[16:], rng.Uint32())
	return k
}

// dnsSigned constructs an NSEC3-shaped tree of 160-bit owner hashes where each
// value names the next owner in circular hash order, while SeekLT itself must
// never wrap at the lower edge.
func dnsSigned(t testing.TB, n int) (*DB, [][]byte) {
	t.Helper()
	db := traceStore(t, Options{})
	rng := rand.New(rand.NewPCG(47, 53))
	rows := make(traceRows, n)
	for i := range rows {
		rows[i].k = traceHash(rng)
	}
	rows.sort()
	for i := range rows {
		rows[i].v = rows[(i+1)%n].k
	}
	rows.install(t, db, "nsec3", TreeConfig{}, 0)
	probes := make([][]byte, 4096)
	probes[0], probes[1] = rows[0].k, make([]byte, 20)
	probes[2], probes[3] = rows[n-1].k, bytes.Repeat([]byte{0xff}, 20)
	for i := 4; i < len(probes); i += 2 {
		probes[i] = rows[rng.IntN(n)].k
		probes[i+1] = traceHash(rng)
	}
	for i, k := range probes {
		if err := dnsPredecessor(db, k, rows); err != nil {
			t.Fatalf("predecessor %d (%x): %v", i, k, err)
		}
	}
	return db, probes
}

func dnsPredecessor(db *DB, k []byte, want traceRows) error {
	return db.View(func(tx *Tx) error {
		tr, err := tx.Tree("nsec3")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		ok := c.SeekLT(k)
		if want != nil {
			return want.position(c, ok, want.lower(k)-1)
		}
		if !ok {
			return c.Err()
		}
		_, err = c.Value()
		return err
	})
}

// BenchmarkDNSSignedPredecessor measures strict-predecessor SeekLT probes over
// high-entropy 160-bit NSEC3 owner hashes.
//
//gofresh:pure
func BenchmarkDNSSignedPredecessor(b *testing.B) {
	const nOwners = 20000
	db, probes := dnsSigned(b, nOwners)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if err := dnsPredecessor(db, probes[i&4095], nil); err != nil {
			b.Fatal(err)
		}
	}
}

func pdbIDs(rng *rand.Rand, keySpace uint32, count int) []uint32 {
	ids := make([]uint32, count)
	for i := range ids {
		ids[i] = rng.Uint32N(keySpace)
	}
	return ids
}

func pdbSeed(t testing.TB, db *DB, cfg TreeConfig, ids []uint32, clock uint64) {
	t.Helper()
	if err := db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.CreateTree("kv", cfg)
		if err != nil {
			return err
		}
		var key []byte
		payload := make([]byte, 220)
		for _, id := range ids {
			clock++
			key = pdbKey(key, id, clock)
			if err := tr.Put(key, payload); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func pdbRows(ids []uint32, clock uint64) traceRows {
	rows := make(traceRows, len(ids))
	v := make([]byte, 220)
	for i, id := range ids {
		rows[i] = traceRow{pdbKey(make([]byte, 0, 32), id, clock+uint64(i)+1), v}
	}
	return rows
}

func checkPDBApply(t testing.TB, db *DB, seed, ids []uint32, payload []byte, count int) {
	t.Helper()
	want := pdbRows(seed, 1<<39)
	for i := range count {
		key := pdbKey(make([]byte, 0, 32), ids[i%len(ids)], 1<<40+uint64(i)+1)
		want = append(want, traceRow{key, payload})
	}
	want.sort()
	if err := want.check(db, "kv"); err != nil {
		t.Fatal(err)
	}
}

const (
	pdbBatchSize    = 32
	pdbReverseSteps = 16
)

type pdbApplyStream struct {
	ids     []uint32
	payload []byte
	key     [32]byte
	ordinal int
}

func (s *pdbApplyStream) batch(db *DB) error {
	return db.Update(context.Background(), func(tx *Tx) error {
		tr, err := tx.Tree("kv")
		if err != nil {
			return err
		}
		for range pdbBatchSize {
			id := s.ids[s.ordinal&(len(s.ids)-1)]
			s.ordinal++
			k := pdbKey(s.key[:0], id, 1<<40+uint64(s.ordinal))
			if err := tr.Put(k, s.payload); err != nil {
				return err
			}
		}
		return nil
	})
}

func pdbReadTrace(t testing.TB, cfg TreeConfig, keySpace uint32, reverse bool) (*DB, [][]byte) {
	t.Helper()
	db := traceStore(t, Options{})
	ids := pdbIDs(rand.New(rand.NewPCG(3, 5)), keySpace, 6*int(keySpace))
	pdbSeed(t, db, cfg, ids, 1<<40)
	rows := pdbRows(ids, 1<<40)
	rows.sort()
	n, rng := 4096, rand.New(rand.NewPCG(17, 19))
	if reverse {
		n, rng = 512, rand.New(rand.NewPCG(23, 29))
	}
	probes := make([][]byte, n)
	for i := range probes {
		k := fmt.Appendf(nil, "acct/%08x/doc", rng.Uint32N(keySpace))
		if reverse {
			k = append(k, bytes.Repeat([]byte{0xff}, 12)...)
		}
		probes[i] = k
		if err := db.View(func(tx *Tx) error {
			tr, err := tx.Tree("kv")
			if err != nil {
				return err
			}
			c := tr.Cursor()
			j := rows.lower(k)
			if !reverse {
				return rows.position(c, c.SeekGE(k), j)
			}
			j--
			ok := c.SeekLT(k)
			for range pdbReverseSteps {
				if err := rows.position(c, ok, j); err != nil || !ok {
					return err
				}
				ok = c.Prev()
				j--
			}
			return rows.position(c, ok, j)
		}); err != nil {
			t.Fatalf("probe %d (%x): %v", i, k, err)
		}
	}
	return db, probes
}

// versionKey encodes an inverted 12-byte HLC followed by a 1-byte record tag
// (SuffixWidth: 13), including logical-clock ties on the wall component and
// varying the leading suffix byte so 12-byte grouping would disagree.
func versionKey(id, version int) []byte {
	k := pdbKey(nil, uint32(id), uint64(version/2)<<56)
	binary.BigEndian.PutUint32(k[len(k)-4:], ^uint32(version&1))
	return append(k, 1)
}

func indexConfig(buffered bool) TreeConfig {
	cfg := TreeConfig{Leaf: LeafSegregated, Branch: BranchSegregated}
	if buffered {
		cfg.Branch = BranchBuffered
		cfg.BufferFence = true
		cfg.SidecarDepth = 2
	}
	return cfg
}

func versionTrace(t testing.TB, state string) (*DB, [][]byte, traceRows, traceRows) {
	t.Helper()
	const ids = 4095
	var all, visible, newest traceRows
	for id := range ids {
		found := false
		for v := 6; v >= 1; v-- {
			if (id%17 == 0 && v <= 4) || (id%5 == 1 && v == 4) {
				continue
			}
			k := versionKey(id, v)
			p := traceRow{k, binary.BigEndian.AppendUint64(nil, uint64(id*10+v))}
			all = append(all, p)
			if v <= 4 {
				visible = append(visible, p)
				if !found {
					newest = append(newest, p)
					found = true
				}
			}
		}
	}
	db := traceStore(t, Options{})
	cfg := indexConfig(state != "unbuffered")
	cfg.SuffixWidth = 13
	changes := 0
	if state == "active" {
		changes = 96 // more than one 4 KiB window of 45-byte messages
	}
	all.install(t, db, "versions", cfg, changes)
	if state == "active" && db.TreeStats().TreeUnitKinds["versions"].Sidecar == 0 {
		t.Fatal("expected sidecar writes in the active version trace")
	}
	probes := make([][]byte, ids+1)
	for i, id := range rand.New(rand.NewPCG(61, 67)).Perm(len(probes)) {
		k := versionKey(id, 4)
		probes[i] = k
		ok, err := versionSeek(db, k, all)
		hit := id < ids && id%17 != 0
		if err != nil || ok != hit {
			t.Fatalf("version seek %x: hit=%v err=%v, want hit=%v", k, ok, err, hit)
		}
	}
	return db, probes, visible, newest
}

func versionSeek(db *DB, k []byte, want traceRows) (bool, error) {
	var hit bool
	err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("versions")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		ok := c.SeekGE(k)
		hit = ok && bytes.HasPrefix(c.Key(), k[:len(k)-13])
		if want != nil {
			return want.position(c, ok, want.lower(k))
		}
		if !hit {
			return c.Err()
		}
		_, err = c.Value()
		return err
	})
	return hit, err
}

func versionScan(db *DB, mode string, minSuffix []byte, want traceRows) (int, error) {
	n := 0
	reverse, logical := mode == "reverse", mode == "logical"
	err := db.View(func(tx *Tx) error {
		tr, err := tx.Tree("versions")
		if err != nil {
			return err
		}
		c := tr.Cursor()
		c.SetSuffixBounds(minSuffix, nil)
		var ok bool
		if reverse {
			ok = c.Last()
		} else {
			ok = c.First()
		}
		for {
			if want != nil {
				i := n
				if reverse {
					i = len(want) - 1 - n
				}
				if err := want.position(c, ok, i); err != nil {
					return err
				}
			} else if ok {
				if _, err := c.Value(); err != nil {
					return err
				}
			}
			if !ok {
				return c.Err()
			}
			n++
			switch {
			case logical:
				ok = c.NextLogical()
			case reverse:
				ok = c.Prev()
			default:
				ok = c.Next()
			}
		}
	})
	return n, err
}

func checkVersionScan(t testing.TB, db *DB, mode string, minSuffix []byte, visible, newest traceRows) int {
	t.Helper()
	want := visible
	if mode == "logical" {
		want = newest
	}
	if _, err := versionScan(db, mode, minSuffix, want); err != nil {
		t.Fatalf("%s: %v", mode, err)
	}
	return len(want)
}

// BenchmarkMVCC13Read measures SuffixWidth: 13 newest-visible point seeks,
// NextLogical version skipping, and SetSuffixBounds selective forward and
// reverse scans across unbuffered, idle-buffered, and active-sidecar trees.
//
//gofresh:pure
func BenchmarkMVCC13Read(b *testing.B) {
	for _, state := range []string{"unbuffered", "idle", "active"} {
		for _, mode := range []string{"seek", "logical", "forward", "reverse"} {
			b.Run(state+"/"+mode, func(b *testing.B) {
				db, probes, visible, newest := versionTrace(b, state)
				b.ReportAllocs()
				if mode == "seek" {
					for i := 0; b.Loop(); i++ {
						if _, err := versionSeek(db, probes[i&4095], nil); err != nil {
							b.Fatal(err)
						}
					}
					return
				}
				minSuffix := probes[0][len(probes[0])-13:]
				count := checkVersionScan(b, db, mode, minSuffix, visible, newest)
				for b.Loop() {
					if n, err := versionScan(db, mode, minSuffix, nil); err != nil || n != count {
						b.Fatalf("%s: %d entries, err=%v, want %d", mode, n, err, count)
					}
				}
				b.ReportMetric(float64(count), "entries/op")
			})
		}
	}
}

const (
	mixedOwners = 512
	mixedWidth  = 16
)

type mixedAccount struct {
	current, previous, reserved []byte
	name                        [2][]byte
}

type mixedMove struct {
	key, from, to []byte
	conflict      []byte
}

type mixedTrace struct {
	accounts []mixedAccount
	batches  [][]mixedMove
}

func newMixedTrace() mixedTrace {
	rng := rand.New(rand.NewPCG(71, 73))
	accounts := make([]mixedAccount, mixedOwners)
	first := 0
	for i, id := range rng.Perm(mixedOwners) {
		accounts[i] = mixedAccount{
			current: versionKey(id, 2), previous: versionKey(id, 1),
			reserved: traceHash(rng), name: [2][]byte{traceHash(rng), traceHash(rng)},
		}
		if bytes.Compare(accounts[i].name[0], accounts[first].name[0]) < 0 {
			first = i
		}
	}
	last := len(accounts) - 1
	accounts[first], accounts[last] = accounts[last], accounts[first]
	trace := mixedTrace{accounts: accounts}
	prev, taken := accounts[last].current, accounts[last].name[0]
	for pass := range 2 {
		for i := 0; i < len(accounts); i += mixedWidth {
			a := accounts[i]
			other := accounts[i+1]
			from, to := a.name[pass], a.name[1-pass]
			batch := []mixedMove{
				{a.current, to, from, from},                      // stale primary
				{a.current, from, other.reserved, other.current}, // reserved name
				{a.current, from, taken, prev},                   // occupied name
			}
			for _, a := range accounts[i : i+mixedWidth] {
				prev, taken = a.current, a.name[1-pass]
				batch = append(batch, mixedMove{a.current, a.name[pass], taken, nil})
			}
			trace.batches = append(trace.batches, batch)
		}
	}
	return trace
}

func (m mixedTrace) rows(done int) (primary, reserved, index traceRows) {
	primary = make(traceRows, 0, 2*mixedOwners)
	reserved = make(traceRows, 0, mixedOwners)
	index = make(traceRows, 0, mixedOwners)
	for i, a := range m.accounts {
		name := a.name[0]
		if i < done && done <= i+mixedOwners {
			name = a.name[1]
		}
		primary = append(primary, traceRow{a.current, name}, traceRow{a.previous, a.reserved})
		reserved = append(reserved, traceRow{a.reserved, a.current})
		index = append(index, traceRow{name, a.current})
	}
	primary.sort()
	reserved.sort()
	index.sort()
	return
}

func (m mixedTrace) check(t testing.TB, db *DB, done int) {
	t.Helper()
	primary, reserved, index := m.rows(done)
	for _, tree := range []struct {
		name string
		rows traceRows
	}{{"primary", primary}, {"reserved", reserved}, {"index", index}} {
		if err := tree.rows.check(db, tree.name); err != nil {
			t.Fatalf("%s after %d transfers: %v", tree.name, done, err)
		}
	}
}

func (m mixedMove) apply(primary, reserved, index *Tree) ([]byte, error) {
	c := primary.Cursor()
	if !c.SeekGE(m.key[:len(m.key)-13]) || !bytes.Equal(c.Key(), m.key) {
		return nil, fmt.Errorf("primary %x: got %x, err=%v", m.key, c.Key(), c.Err())
	}
	current, err := c.Value()
	if err != nil || !bytes.Equal(current, m.from) {
		return current, err
	}
	if owner, ok, err := reserved.Get(m.to); err != nil || ok {
		return owner, err
	}
	if owner, ok, err := index.Get(m.to); err != nil || ok {
		return owner, err
	}
	if ok, err := index.Delete(current); err != nil || !ok {
		return nil, fmt.Errorf("delete index %x: found=%v err=%v", current, ok, err)
	}
	if err := index.Put(m.to, m.key); err != nil {
		return nil, err
	}
	return nil, primary.Put(m.key, m.to)
}

func mixedUpdate(db *DB, batch []mixedMove, check bool) error {
	return db.Update(context.Background(), func(tx *Tx) error {
		primary, err := tx.Tree("primary")
		if err != nil {
			return err
		}
		reserved, err := tx.Tree("reserved")
		if err != nil {
			return err
		}
		index, err := tx.Tree("index")
		if err != nil {
			return err
		}
		moved := 0
		for _, move := range batch {
			conflict, err := move.apply(primary, reserved, index)
			if err != nil {
				return err
			}
			if check && !bytes.Equal(conflict, move.conflict) {
				return fmt.Errorf("transfer %x to %x: conflict %x, want %x", move.key, move.to, conflict, move.conflict)
			}
			if conflict == nil {
				moved++
			}
		}
		if moved != mixedWidth {
			return fmt.Errorf("moved %d names, want %d", moved, mixedWidth)
		}
		return nil
	})
}

func (m mixedTrace) prepare(t testing.TB, db *DB, buffered bool) {
	t.Helper()
	ctx := context.Background()
	primary, reserved, index := m.rows(0)
	primary.install(t, db, "primary", TreeConfig{SuffixWidth: 13}, 0)
	reserved.install(t, db, "reserved", indexConfig(buffered), 0)
	index.install(t, db, "index", indexConfig(buffered), mixedWidth)
	if err := db.Checkpoint(ctx); err != nil {
		t.Fatalf("post-install checkpoint: %v", err)
	}
	start := db.TreeStats()
	prev := start.TreeUnitKinds["index"]
	fills, drains := 0, 0
	for i, batch := range m.batches {
		if err := mixedUpdate(db, batch, true); err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		m.check(t, db, (i+1)*mixedWidth)
		now := db.TreeStats().TreeUnitKinds["index"]
		if now.Leaf > prev.Leaf {
			drains++
		} else if now.Branch > prev.Branch {
			fills++
		}
		prev = now
	}
	if buffered && (fills < 2 || drains < 2 || prev.Sidecar <= start.TreeUnitKinds["index"].Sidecar) {
		t.Fatalf("expected repeated fills and drains with spills: fills=%d drains=%d index=%+v", fills, drains, prev)
	}
	if err := db.Checkpoint(ctx); err != nil {
		t.Fatalf("post-warmup checkpoint: %v", err)
	}
}

func (m mixedTrace) finish(t testing.TB, db *DB, buffered bool, before, after TreeStats) {
	t.Helper()
	if after.TreeUnits["reserved"] != before.TreeUnits["reserved"] {
		t.Fatal("reserved index was not quiescent")
	}
	start, end := before.TreeUnitKinds["index"], after.TreeUnitKinds["index"]
	if end.Leaf <= start.Leaf || (buffered && end.Sidecar <= start.Sidecar) {
		t.Fatalf("missing sustained index work: %+v -> %+v", start, end)
	}
	m.check(t, db, 0)
}

// BenchmarkMVCCMixed measures full 64-commit anchored cycles (followed by one
// cycle-end Checkpoint so retired units recycle in steady state) of mixed
// primary and secondary-index batches (16 compare-and-swap transfers plus 1
// stale primary read and 2 secondary-index conflict reads per commit) across
// file and memory backends and unbuffered vs buffered secondary-index policies.
//
//gofresh:pure
func BenchmarkMVCCMixed(b *testing.B) {
	ctx := context.Background()
	for _, backend := range []string{"file", "memory"} {
		for _, policy := range []string{"unbuffered", "buffered"} {
			b.Run(backend+"/"+policy, func(b *testing.B) {
				db := traceStore(b, Options{Memory: backend == "memory", Anchored: true})
				trace := newMixedTrace()
				buffered := policy == "buffered"
				trace.prepare(b, db, buffered)
				// Run one post-checkpoint cycle + checkpoint before sampling stats so the
				// allocator free pool and frontier settle to their steady-state working set.
				for _, batch := range trace.batches {
					if err := mixedUpdate(db, batch, false); err != nil {
						b.Fatal(err)
					}
				}
				if err := db.Checkpoint(ctx); err != nil {
					b.Fatal(err)
				}
				before := db.Stats()
				beforeTrees := db.TreeStats()
				n := 0
				b.ReportAllocs()
				for b.Loop() {
					for _, batch := range trace.batches {
						if err := mixedUpdate(db, batch, false); err != nil {
							b.Fatal(err)
						}
						n++
					}
					if err := db.Checkpoint(ctx); err != nil {
						b.Fatal(err)
					}
				}
				after := db.Stats()
				afterTrees := db.TreeStats()
				trace.finish(b, db, buffered, beforeTrees, afterTrees)
				reportTraceWrites(b, db, before, after, beforeTrees, afterTrees, n, "primary", "index")
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n), "ns/batch")
				start, end := beforeTrees.TreeUnitKinds["index"], afterTrees.TreeUnitKinds["index"]
				b.ReportMetric(float64(end.Leaf-start.Leaf)/float64(n), "index-leaf-units/batch")
				b.ReportMetric(float64(end.Sidecar-start.Sidecar)/float64(n), "index-sidecar-units/batch")
			})
		}
	}
}

func TestConsumerWorkloadsMatchModel(t *testing.T) {
	t.Run("DNS", func(t *testing.T) {
		const hosts = 256
		db, want := dnsZoneTrace(t, hosts)
		dnsPointKeys(t, db, want, hosts)
		for i, q := range dnsBuildQueries(rand.New(rand.NewPCG(7, 9)), hosts, 4096) {
			if err := q.resolve(db, want); err != nil {
				t.Fatalf("query %d: %v", i, err)
			}
		}
		dnsSigned(t, 20000)
	})
	t.Run("MVCC12Apply", func(t *testing.T) {
		db := traceStore(t, Options{Anchored: true})
		seed := pdbIDs(rand.New(rand.NewPCG(41, 43)), 512, 1024)
		pdbSeed(t, db, TreeConfig{SuffixWidth: 12, Branch: BranchBuffered, SidecarDepth: 1}, seed, 1<<39)
		ids := pdbIDs(rand.New(rand.NewPCG(11, 13)), 512, 64)
		payload := bytes.Repeat([]byte{0xab}, 220)
		before := db.Stats()
		stream := pdbApplyStream{ids: ids, payload: payload}
		for batch := range 3 {
			if err := stream.batch(db); err != nil {
				t.Fatal(err)
			}
			checkPDBApply(t, db, seed, ids, payload, (batch+1)*pdbBatchSize)
		}
		traceLiveUnits(t, db, before, db.Stats(), 3)
	})
	for _, pc := range pdbConfigs() {
		t.Run("MVCC12Read/"+pc.name, func(t *testing.T) {
			pdbReadTrace(t, pc.cfg, 512, false)
			pdbReadTrace(t, pc.cfg, 512, true)
		})
	}
	for _, state := range []string{"unbuffered", "idle", "active"} {
		t.Run("MVCC13/"+state, func(t *testing.T) {
			db, probes, visible, newest := versionTrace(t, state)
			for _, mode := range []string{"logical", "forward", "reverse"} {
				checkVersionScan(t, db, mode, probes[0][len(probes[0])-13:], visible, newest)
			}
		})
	}
	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("MVCCMixed/buffered=%v", buffered), func(t *testing.T) {
			db := traceStore(t, Options{Anchored: true})
			trace := newMixedTrace()
			trace.prepare(t, db, buffered)
			before := db.Stats()
			beforeTrees := db.TreeStats()
			for _, batch := range trace.batches {
				if err := mixedUpdate(db, batch, false); err != nil {
					t.Fatal(err)
				}
			}
			after := db.Stats()
			afterTrees := db.TreeStats()
			trace.finish(t, db, buffered, beforeTrees, afterTrees)
			traceLiveUnits(t, db, before, after, len(trace.batches))
		})
	}
}
