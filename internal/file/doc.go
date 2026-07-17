// Package file owns the database file's fixed structures outside node
// pages: the meta slots and recovery over them. The last durable meta
// root denotes a complete, consistent state, so recovery is root
// selection — never log replay.
package file
