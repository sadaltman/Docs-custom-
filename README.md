# Docs++ Distributed FS (C)

Interactive Client, Name Server (NS), and Storage Server (SS) implementing the course project protocol with folders, access requests, and checkpoints.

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

- Core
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

- Folders (hierarchical storage)
  - CREATEFOLDER <path>
  - MOVE <filename> <folder>  (owner-only; no overwrite)
  - VIEWFOLDER <folder> [-l|-a|-al]
  - LISTFOLDERS [-a|-l]

- Access Requests (bonus)
  - REQUESTACCESS <filename> <R|W>
  - LISTREQUESTS <filename>
  - RESPONDREQUEST <filename> <user> <approve|deny> <R|W>

- Checkpoints (bonus)
  - CHECKPOINT <filename> <tag>
  - LISTCHECKPOINTS <filename>
  - VIEWCHECKPOINT <filename> <tag>
  - REVERT <filename> <tag>

- Misc
  - exit

## Protocol highlights (client side)

- NS interactions use single-line commands; multi-line responses are wrapped between `RES_DATA_START` and `RES_DATA_END`. Errors come as `RES_ERROR ...`.
- SS reads use `REQ_READ` followed by a data stream ending in `RES_DATA_END`.
- SS stream uses `REQ_STREAM` and returns `DATA_STREAM_WORD <word>` messages, ending with `DATA_STREAM_END`.
- SS write uses `REQ_WRITE_LOCK`, then repeated `DATA_WRITE_UPDATE <word_index> <content>` messages, finishes with `CMD_WRITE_RELEASE` and a final ACK from the SS.
- Folder commands are mediated by the NS and applied at the SS to mirror directory structure for data and meta.
- Checkpoint commands are sent NS→SS as:
  - `CMD_CHECKPOINT <file> <tag>` → `ACK_CHECKPOINT <file> <tag> OK|FAIL`
  - `CMD_LISTCHECKPOINTS <file>` → `RES_DATA_START` ... `RES_DATA_END`
  - `CMD_VIEWCHECKPOINT <file> <tag>` → `RES_DATA_START` file bytes `RES_DATA_END`
  - `CMD_REVERT <file> <tag>` → `ACK_REVERT <file> <tag> OK|FAIL`

This client prints server messages as received and handles multi-chunk data correctly until the terminating marker is found.

## Notes

- The Name Server maintains in-memory maps and a simple LRU cache for file lookups, and mediates CREATE/DELETE while returning locations for READ/WRITE/STREAM.
- The Storage Server registers with the Name Server, serves client READ/STREAM/WRITE/UNDO, and handles sentence-level write locking with undo backup.
- Data directory layout on SS:
  - Files and write artifacts
    - `<data_dir>/files/<filename>`
    - `<data_dir>/files/<filename>.tmp` during write
    - `<data_dir>/files/<filename>.undo` for undo
  - Metadata
    - `<data_dir>/meta/<filename>.meta` for metadata (owner and ACL)
  - Checkpoints
    - `<data_dir>/checkpoints/<filename path mirrored>/<tag>.ckpt`

### Folders

- Folder structure is mirrored under both `files/` and `meta/` on the SS.
- NS persists a list of created folders and their owners; these are loaded at startup and saved when new folders are created.
- MOVE semantics: owner-only operation; moving a file into a folder will not overwrite existing destinations.

### Access Requests

- Users can request R or W access to a file (`REQUESTACCESS`).
- Owners can list and respond to pending requests (`LISTREQUESTS`, `RESPONDREQUEST`).
- NS updates its ACLs and instructs SS to persist grant/deny outcomes in the `.meta` files.

### Checkpoints

- CHECKPOINT requires write access; REVERT requires write access.
- LISTCHECKPOINTS and VIEWCHECKPOINT require read access.
- Tags are sanitized to contain only `[A-Za-z0-9_-]` (other characters are replaced with `_`).
- Checkpoints are stored under `<data_dir>/checkpoints` mirroring the file's folder hierarchy and persist across NS/SS restarts.

## Persistence and ACLs

- Storage Servers persist metadata per file in `<data_dir>/meta/<file>.meta`:
  - Format:
    - `owner=<user>` (one line)
    - zero or more `read=<user>` lines
    - zero or more `write=<user>` lines
- Access requests are recorded in meta and synchronized by NS commands so that approvals/denials persist.
- Folder registry is persisted by NS and reloaded on start.
- Checkpoints are plain files under `<data_dir>/checkpoints/...` and survive process restarts.

## Quick demo (checkpoints)

1) Create a file and write content
  - `CREATE mycp.txt`
  - `WRITE mycp.txt 0` then `1 Hello world.` and `ETIRW`
2) Create a checkpoint and list
  - `CHECKPOINT mycp.txt v1`
  - `LISTCHECKPOINTS mycp.txt`
3) Modify, view checkpoint, and revert
  - `WRITE mycp.txt 0` then `2 brave` and `ETIRW`
  - `VIEWCHECKPOINT mycp.txt v1`
  - `REVERT mycp.txt v1`
- On startup/registration, each Storage Server advertises every file with its OWNER and ACLs to the Name Server. The Name Server rebuilds both the file location map and in-memory ACLs from these announcements.
- When you change permissions via `ADDACCESS` or `REMACCESS`, the Name Server updates its in-memory ACL and also instructs the Storage Server to persist the change to the `.meta` file.
- Users currently exist only in Name Server memory (ephemeral). Files and ACLs persist on disk at the Storage Server.
