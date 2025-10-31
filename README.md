# Docs++ Distributed FS (C)

Interactive Client, Name Server, and Storage Server implementing the course project protocol.

## Build

```
make
```

Produces:
- `./client`
- `./nameserver`
- `./storageserver`

## Run: Name Server

```
./nameserver <port>
```

## Run: Storage Server

```
./storageserver <ns_ip> <ns_port> <client_listen_port> <data_dir>
```

Example:

```
./nameserver 5001
./storageserver 127.0.0.1 5001 6001 ./data
```

## Run: Client

```
./client <ns_ip> <ns_port>
```

You'll be prompted for a username. Then use the shell-like interface:

- VIEW [-a|-l|-al]
- LIST
- CREATE <filename>
- DELETE <filename>
- INFO <filename>
- ADDACCESS -R|-W <filename> <username>
- REMACCESS <filename> <username>
- EXEC <filename>
- READ <filename>
- STREAM <filename>
- WRITE <filename> <sentence_number>
  - Then issue repeated updates as: `<word_index> <content>` and finish with `ETIRW`
- UNDO <filename>
- exit

## Protocol highlights (client side)

- NS interactions use single-line commands; multi-line responses are wrapped between `RES_DATA_START` and `RES_DATA_END`. Errors come as `RES_ERROR ...`.
- SS reads use `REQ_READ` followed by a data stream ending in `RES_DATA_END`.
- SS stream uses `REQ_STREAM` and returns `DATA_STREAM_WORD <word>` messages, ending with `DATA_STREAM_END`.
- SS write uses `REQ_WRITE_LOCK`, then repeated `DATA_WRITE_UPDATE <word_index> <content>` messages, finishes with `CMD_WRITE_RELEASE` and a final ACK from the SS.

This client prints server messages as received and handles multi-chunk data correctly until the terminating marker is found.

## Notes

- The Name Server maintains in-memory maps and a simple LRU cache for file lookups, and mediates CREATE/DELETE while returning locations for READ/WRITE/STREAM.
- The Storage Server registers with the Name Server, serves client READ/STREAM/WRITE/UNDO, and handles sentence-level write locking with undo backup.
- Data directory layout on SS:
  - `<data_dir>/files/<filename>`
  - `<data_dir>/files/<filename>.tmp` during write
  - `<data_dir>/files/<filename>.undo` for undo
  - `<data_dir>/meta/<filename>.meta` for metadata (owner and ACL)

## Persistence and ACLs

- Storage Servers persist metadata per file in `<data_dir>/meta/<file>.meta`:
  - Format:
    - `owner=<user>` (one line)
    - zero or more `read=<user>` lines
    - zero or more `write=<user>` lines
- On startup/registration, each Storage Server advertises every file with its OWNER and ACLs to the Name Server. The Name Server rebuilds both the file location map and in-memory ACLs from these announcements.
- When you change permissions via `ADDACCESS` or `REMACCESS`, the Name Server updates its in-memory ACL and also instructs the Storage Server to persist the change to the `.meta` file.
- Users currently exist only in Name Server memory (ephemeral). Files and ACLs persist on disk at the Storage Server.
