#ifndef COMMON_H
#define COMMON_H

/* Common protocol error codes and helpers used across NameServer/StorageServer/Client */

/* Numeric error codes (universal) */
#define ERR_OK 0
#define ERR_UNKNOWN_COMMAND 1
#define ERR_FILE_NOT_FOUND 2
#define ERR_ACCESS_DENIED 3
#define ERR_FILE_EXISTS 4
#define ERR_NO_SS_AVAILABLE 5
#define ERR_SS_COMMUNICATION 6
#define ERR_INVALID_ARGS 7
#define ERR_LOCKED 8
#define ERR_INVALID_INDEX 9
#define ERR_INTERNAL 10

/* Helper macro to stringify codes when needed */
#define STR(x) #x

#endif /* COMMON_H */
