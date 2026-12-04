# Storage images from 78299fd

These durable snapshots were produced by the storage simulator at commit
`78299fdff9f4dfe6932931b58efba4c2b8e5d595`. Each archive stores the durable
directory entries and inode bytes from one device. An entry contains the
little-endian inode ID (8 bytes), name length (2 bytes), image length (8
bytes), UTF-8 path, and the inode image. The importer restores the original
identity used by the WAL and doublewrite headers.

- `checkpoint.image` holds a checkpoint with an updated and fragmented leaf,
  an inline-threshold row, and an overflow row.
- `loser.image` adds an active loser with a leaf edit and a separate temporary
  tree with an overflow row. The original engine flushed its pages and WAL
  before the snapshot.
- `multirecord.image` follows a baseline restart and checkpoint. The baseline
  frame encoder appended a two-record begin/rollback frame for transaction 500.
- `retained-clr.image` comes from the retained-structure sweep immediately
  after the savepoint rollback. The remaining records include retained split
  history and compensation.
- `doublewrite.image` comes from the repair sweep before repair. The durable
  home file contains a torn page and a short tail. The original sidecar
  retains the staged pages.

The simulator verifies recovered contents, ownership, and checkpoint/reopen
behavior. It also compares the two-record frame byte for byte and validates
doublewrite repair before WAL replay can alter the home images.
