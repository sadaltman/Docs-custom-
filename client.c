#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include "common.h"

/* Global constants */
#define BUF_CMD 1024
#define BUF_RESP 1024
#define BUF_DATA 4096

/* Protocol keywords */
#define KW_RES_OK "RES_OK"
#define KW_RES_ERROR "RES_ERROR"
#define KW_RES_DATA_START "RES_DATA_START"
#define KW_RES_DATA_END "RES_DATA_END"
#define KW_RES_LOCATION "RES_LOCATION"
#define KW_DATA_STREAM_WORD "DATA_STREAM_WORD"
#define KW_DATA_STREAM_END "DATA_STREAM_END"

/* Forward declarations */
int connect_to_server(char* ip, int port);
int get_ss_location(int ns_socket_fd, char* username, char* filename, char* operation, char* ip_buffer, int* port_buffer);
void run_shell(int ns_socket_fd, char* username);
void handle_command(int ns_socket_fd, char* username, char* command, char** args);

/* Handlers */
void handle_view(int ns_socket_fd, char* username, char** args);
void handle_list(int ns_socket_fd, char* username, char** args);
void handle_info(int ns_socket_fd, char* username, char** args);
void handle_exec(int ns_socket_fd, char* username, char** args);

void handle_create(int ns_socket_fd, char* username, char** args);
void handle_delete(int ns_socket_fd, char* username, char** args);
void handle_createfolder(int ns_socket_fd, char* username, char** args);
void handle_move(int ns_socket_fd, char* username, char** args);
void handle_viewfolder(int ns_socket_fd, char* username, char** args);
void handle_listfolders(int ns_socket_fd, char* username, char** args);
void handle_addaccess(int ns_socket_fd, char* username, char** args);
void handle_remaccess(int ns_socket_fd, char* username, char** args);
// Bonus: Access Requests
void handle_requestaccess(int ns_socket_fd, char* username, char** args);
void handle_listrequests(int ns_socket_fd, char* username, char** args);
void handle_respondrequest(int ns_socket_fd, char* username, char** args);
// Bonus: Checkpoints
void handle_checkpoint(int ns_socket_fd, char* username, char** args);
void handle_listcheckpoints(int ns_socket_fd, char* username, char** args);
void handle_viewcheckpoint(int ns_socket_fd, char* username, char** args);
void handle_revertcheckpoint(int ns_socket_fd, char* username, char** args);

void handle_read(int ns_socket_fd, char* username, char** args);
void handle_stream(int ns_socket_fd, char* username, char** args);
void handle_undo(int ns_socket_fd, char* username, char** args);
void handle_write(int ns_socket_fd, char* username, char** args);

/* Utility helpers */
static int send_all(int sockfd, const char* buf, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t n = send(sockfd, buf + total, len - total, 0);
        if (n <= 0) return -1;
        total += (size_t)n;
    }
    return 0;
}

static int send_line(int sockfd, const char* line) {
    return send_all(sockfd, line, strlen(line));
}

static int starts_with(const char* s, const char* pfx) {
    size_t ls = strlen(s), lp = strlen(pfx);
    return ls >= lp && strncmp(s, pfx, lp) == 0;
}

static void strip_newline(char* s) {
    if (!s) return;
    size_t n = strlen(s);
    if (n > 0 && s[n-1] == '\n') s[n-1] = '\0';
}

/* Helper to parse and display error with code */
static void print_error_message(const char* err_line) {
    // Expected format: "RES_ERROR <code> <message>\n"
    int code = -1;
    char msg[512] = "";
    
    const char* after_keyword = err_line + strlen(KW_RES_ERROR);
    while (*after_keyword == ' ') after_keyword++;
    
    if (sscanf(after_keyword, "%d", &code) == 1) {
        // Skip code and extract message
        const char* msg_start = after_keyword;
        while (*msg_start && (*msg_start >= '0' && *msg_start <= '9')) msg_start++;
        while (*msg_start == ' ') msg_start++;
        strncpy(msg, msg_start, sizeof(msg)-1);
        msg[sizeof(msg)-1] = '\0';
        // Remove trailing newline
        size_t len = strlen(msg);
        if (len > 0 && msg[len-1] == '\n') msg[len-1] = '\0';
        
        fprintf(stderr, "ERROR [%d]: %s\n", code, msg);
    } else {
        // Fallback: no numeric code found, print as-is
        fputs(err_line, stderr);
    }
}

static void print_until_end_marker_initial(int sockfd) {
    char buf[BUF_DATA + 1];
    int first_chunk = 1;
    for (;;) {
        ssize_t n = recv(sockfd, buf, BUF_DATA, 0);
        if (n <= 0) {
            fprintf(stderr, "ERROR: Connection closed while receiving data.\n");
            break;
        }
        buf[n] = '\0';

        if (first_chunk) {
            if (starts_with(buf, KW_RES_ERROR)) {
                // Ensure we read the full error line even if TCP splits it
                char acc[BUF_RESP * 8 + 1]; size_t used = 0;
                size_t len = strlen(buf);
                if (len > sizeof(acc) - 1) len = sizeof(acc) - 1;
                memcpy(acc, buf, len); used = len; acc[used] = '\0';
                // If we didn't receive a full line yet, keep reading until a newline
                while (strchr(acc, '\n') == NULL && used < sizeof(acc) - 1) {
                    ssize_t m = recv(sockfd, buf, BUF_DATA, 0);
                    if (m <= 0) break;
                    size_t copy = (size_t)m;
                    if (copy > sizeof(acc) - 1 - used) copy = sizeof(acc) - 1 - used;
                    memcpy(acc + used, buf, copy); used += copy; acc[used] = '\0';
                }
                print_error_message(acc);
                break;
            }
            // Skip RES_DATA_START if present
            char* p = strstr(buf, KW_RES_DATA_START);
            if (p) {
                p += strlen(KW_RES_DATA_START);
                if (*p == '\n' || *p == ' ') p++;
            } else {
                p = buf; // no explicit start marker present
            }
            char* end = strstr(p, KW_RES_DATA_END);
            if (end) {
                // Print up to before end marker
                *end = '\0';
                fputs(p, stdout);
                break;
            } else {
                fputs(p, stdout);
            }
            first_chunk = 0;
        } else {
            char* end = strstr(buf, KW_RES_DATA_END);
            if (end) {
                *end = '\0';
                fputs(buf, stdout);
                break;
            } else {
                fputs(buf, stdout);
            }
        }
    }
}

static void recv_one_response(int sockfd) {
    char resp[BUF_RESP + 1];
    ssize_t n = recv(sockfd, resp, BUF_RESP, 0);
    if (n <= 0) {
        fprintf(stderr, "ERROR: No response from server.\n");
        return;
    }
    resp[n] = '\0';
    fputs(resp, stdout);
}

int connect_to_server(char* ip, int port) {
    int sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        perror("socket");
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    addr.sin_addr.s_addr = inet_addr(ip);

    if (connect(sockfd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("connect");
        close(sockfd);
        return -1;
    }
    return sockfd;
}

int get_ss_location(int ns_socket_fd, char* username, char* filename, char* operation, char* ip_buffer, int* port_buffer) {
    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_LOCATION %s %s %s\n", username, filename, operation);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_LOCATION.\n");
        return -1;
    }
    char resp[BUF_RESP + 1];
    ssize_t n = recv(ns_socket_fd, resp, BUF_RESP, 0);
    if (n <= 0) {
        fprintf(stderr, "ERROR: No response to REQ_LOCATION.\n");
        return -1;
    }
    resp[n] = '\0';
    if (starts_with(resp, KW_RES_ERROR)) {
        print_error_message(resp);
        return -1;
    }
    if (starts_with(resp, KW_RES_LOCATION)) {
        // Expect: RES_LOCATION <ip> <port>
        char ip[128];
        int port = 0;
        if (sscanf(resp, "RES_LOCATION %127s %d", ip, &port) == 2) {
            strcpy(ip_buffer, ip);
            *port_buffer = port;
            return 0;
        }
    }
    fprintf(stderr, "ERROR: Malformed RES_LOCATION: %s\n", resp);
    return -1;
}

void handle_view(int ns_socket_fd, char* username, char** args) {
    char flags[8] = "NULL";
    if (args[0]) {
        strncpy(flags, args[0], sizeof(flags)-1);
        flags[sizeof(flags)-1] = '\0';
    }
    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_VIEW %s %s\n", username, flags);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_VIEW.\n");
        return;
    }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_list(int ns_socket_fd, char* username, char** args) {
    (void)args;
    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_LIST_USERS %s\n", username);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_LIST_USERS.\n");
        return;
    }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_info(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) {
        fprintf(stderr, "Usage: INFO <filename>\n");
        return;
    }
    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_INFO %s %s\n", username, args[0]);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_INFO.\n");
        return;
    }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_exec(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) {
        fprintf(stderr, "Usage: EXEC <filename>\n");
        return;
    }
    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_EXEC %s %s\n", username, args[0]);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_EXEC.\n");
        return;
    }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_create(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) {
        fprintf(stderr, "Usage: CREATE <filename>\n");
        return;
    }
    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_CREATE %s %s\n", username, args[0]);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_CREATE.\n");
        return;
    }
    recv_one_response(ns_socket_fd);
}

void handle_delete(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) {
        fprintf(stderr, "Usage: DELETE <filename>\n");
        return;
    }
    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_DELETE %s %s\n", username, args[0]);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_DELETE.\n");
        return;
    }
    recv_one_response(ns_socket_fd);
}

void handle_addaccess(int ns_socket_fd, char* username, char** args) {
    // Expect: ADDACCESS -R|-W <filename> <target_user>
    if (!args[0] || !args[1] || !args[2]) {
        fprintf(stderr, "Usage: ADDACCESS -R|-W <filename> <username>\n");
        return;
    }
    char flag[8];
    strncpy(flag, args[0], sizeof(flag)-1);
    flag[sizeof(flag)-1] = '\0';
    char req[BUF_CMD];
    // Note: order: username filename target_username flag
    snprintf(req, sizeof(req), "REQ_ADDACCESS %s %s %s %s\n", username, args[1], args[2], flag);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_ADDACCESS.\n");
        return;
    }
    recv_one_response(ns_socket_fd);
}

void handle_remaccess(int ns_socket_fd, char* username, char** args) {
    // Expect: REMACCESS <filename> <target_user>
    if (!args[0] || !args[1]) {
        fprintf(stderr, "Usage: REMACCESS <filename> <username>\n");
        return;
    }
    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_REMACCESS %s %s %s\n", username, args[0], args[1]);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_REMACCESS.\n");
        return;
    }
    recv_one_response(ns_socket_fd);
}

void handle_requestaccess(int ns_socket_fd, char* username, char** args) {
    // REQUESTACCESS <filename> <R|W>
    if (!args[0] || !args[1]) {
        fprintf(stderr, "Usage: REQUESTACCESS <filename> <R|W>\n");
        return;
    }
    char typ = args[1][0];
    if (!(typ == 'R' || typ == 'W')) { fprintf(stderr, "ERROR: type must be R or W\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_REQUESTACCESS %s %s %c\n", username, args[0], typ);
    if (send_line(ns_socket_fd, req) < 0) { fprintf(stderr, "ERROR: Failed to send REQ_REQUESTACCESS.\n"); return; }
    recv_one_response(ns_socket_fd);
}

void handle_listrequests(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) { fprintf(stderr, "Usage: LISTREQUESTS <filename>\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_LISTREQUESTS %s %s\n", username, args[0]);
    if (send_line(ns_socket_fd, req) < 0) { fprintf(stderr, "ERROR: Failed to send REQ_LISTREQUESTS.\n"); return; }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_respondrequest(int ns_socket_fd, char* username, char** args) {
    // RESPONDREQUEST <filename> <user> <approve|deny> <R|W>
    if (!args[0] || !args[1] || !args[2] || !args[3]) {
        fprintf(stderr, "Usage: RESPONDREQUEST <filename> <user> <approve|deny> <R|W>\n");
        return;
    }
    char typ = args[3][0]; if (!(typ == 'R' || typ == 'W')) { fprintf(stderr, "ERROR: type must be R or W\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_RESPONDREQUEST %s %s %s %s %c\n", username, args[0], args[1], args[2], typ);
    if (send_line(ns_socket_fd, req) < 0) { fprintf(stderr, "ERROR: Failed to send REQ_RESPONDREQUEST.\n"); return; }
    recv_one_response(ns_socket_fd);
}

void handle_read(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) {
        fprintf(stderr, "Usage: READ <filename>\n");
        return;
    }
    char ip[128]; int port = 0;
    if (get_ss_location(ns_socket_fd, username, args[0], "READ", ip, &port) < 0) return;
    int ssfd = connect_to_server(ip, port);
    if (ssfd < 0) return;

    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_READ %s %s\n", username, args[0]);
    if (send_line(ssfd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_READ.\n");
        close(ssfd);
        return;
    }
    print_until_end_marker_initial(ssfd);
    close(ssfd);
}

void handle_stream(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) {
        fprintf(stderr, "Usage: STREAM <filename>\n");
        return;
    }
    char ip[128]; int port = 0;
    if (get_ss_location(ns_socket_fd, username, args[0], "STREAM", ip, &port) < 0) return;
    int ssfd = connect_to_server(ip, port);
    if (ssfd < 0) return;

    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_STREAM %s %s\n", username, args[0]);
    if (send_line(ssfd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_STREAM.\n");
        close(ssfd);
        return;
    }

    char resp[BUF_RESP + 1];
    for (;;) {
        ssize_t n = recv(ssfd, resp, BUF_RESP, 0);
        if (n <= 0) {
            fprintf(stderr, "ERROR: Storage Server disconnected mid-stream.\n");
            break;
        }
        resp[n] = '\0';
        if (strstr(resp, KW_DATA_STREAM_END)) {
            break;
        }
        if (starts_with(resp, KW_DATA_STREAM_WORD)) {
            // Expect: DATA_STREAM_WORD <word>\n
            char *p = resp + strlen(KW_DATA_STREAM_WORD);
            while (*p == ' ' || *p == '\t') p++;
            // Print word as-is
            fputs(p, stdout);
            fflush(stdout);
            usleep(100000); // 0.1s
        } else {
            // Unknown chunk; print as-is for debugging
            fputs(resp, stdout);
        }
    }

    close(ssfd);
}

void handle_undo(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) {
        fprintf(stderr, "Usage: UNDO <filename>\n");
        return;
    }
    char ip[128]; int port = 0;
    if (get_ss_location(ns_socket_fd, username, args[0], "WRITE", ip, &port) < 0) return;
    int ssfd = connect_to_server(ip, port);
    if (ssfd < 0) return;

    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_UNDO %s %s\n", username, args[0]);
    if (send_line(ssfd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_UNDO.\n");
        close(ssfd);
        return;
    }
    recv_one_response(ssfd);
    close(ssfd);
}

void handle_write(int ns_socket_fd, char* username, char** args) {
    if (!args[0] || !args[1]) {
        fprintf(stderr, "Usage: WRITE <filename> <sentence_number>\n");
        return;
    }
    // Validate that sentence_number is a non-negative integer
    const char* sidx = args[1];
    if (*sidx == '\0') { fprintf(stderr, "Usage: WRITE <filename> <sentence_number>\n"); return; }
    for (const char* p = sidx; *p; ++p) {
        if (*p < '0' || *p > '9') { fprintf(stderr, "ERROR: sentence_number must be a non-negative integer.\n"); return; }
    }
    char ip[128]; int port = 0;
    if (get_ss_location(ns_socket_fd, username, args[0], "WRITE", ip, &port) < 0) return;
    int ssfd = connect_to_server(ip, port);
    if (ssfd < 0) return;

    char req[BUF_CMD];
    snprintf(req, sizeof(req), "REQ_WRITE_LOCK %s %s %s\n", username, args[0], args[1]);
    if (send_line(ssfd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_WRITE_LOCK.\n");
        close(ssfd);
        return;
    }

    char resp[BUF_RESP + 1];
    ssize_t n = recv(ssfd, resp, BUF_RESP, 0);
    if (n <= 0) {
        fprintf(stderr, "ERROR: No response to REQ_WRITE_LOCK.\n");
        close(ssfd);
        return;
    }
    resp[n] = '\0';
    if (starts_with(resp, KW_RES_ERROR)) {
        print_error_message(resp);
        close(ssfd);
        return;
    }

    // Got OK, enter update loop
    fputs(resp, stdout); // Print confirmation
    printf("Sentence locked. Enter updates:\n");

    for (;;) {
        printf("> ");
        fflush(stdout);
        char inner_line[BUF_CMD];
        if (!fgets(inner_line, sizeof(inner_line), stdin)) {
            // Treat EOF as release
            strcpy(inner_line, "ETIRW\n");
        }
        if (strcmp(inner_line, "ETIRW\n") == 0 || strcmp(inner_line, "ETIRW") == 0) {
            const char* rel = "CMD_WRITE_RELEASE\n";
            if (send_line(ssfd, rel) < 0) {
                fprintf(stderr, "ERROR: Failed to send CMD_WRITE_RELEASE.\n");
            }
            break;
        }
        char* content = strchr(inner_line, ' ');
        if (!content || *(content + 1) == '\n' || *(content + 1) == '\0') {
            fprintf(stderr, "Invalid format. Usage: <word_index> <content>\n");
            continue;
        }
        *content = '\0';
        content++;
        // Validate word_index is a non-negative integer
        int valid = 1; if (*inner_line == '\0') valid = 0; else {
            for (char* p = inner_line; *p; ++p) { if (*p < '0' || *p > '9') { valid = 0; break; } }
        }
        if (!valid) {
            fprintf(stderr, "ERROR: word_index must be a non-negative integer.\n");
            continue;
        }
        int word_index = atoi(inner_line);
        char update[BUF_CMD + 32];
        snprintf(update, sizeof(update), "DATA_WRITE_UPDATE %d %s", word_index, content);
        if (send_line(ssfd, update) < 0) {
            fprintf(stderr, "ERROR: Failed to send DATA_WRITE_UPDATE.\n");
            break;
        }
        // Read and print response
        recv_one_response(ssfd);
    }

    // Final ACK for release
    recv_one_response(ssfd);
    close(ssfd);
}

void handle_command(int ns_socket_fd, char* username, char* command, char** args) {
    if (strcmp(command, "VIEW") == 0) {
        handle_view(ns_socket_fd, username, args);
    } else if (strcmp(command, "LIST") == 0) {
        handle_list(ns_socket_fd, username, args);
    } else if (strcmp(command, "CREATE") == 0) {
        handle_create(ns_socket_fd, username, args);
    } else if (strcmp(command, "DELETE") == 0) {
        handle_delete(ns_socket_fd, username, args);
    } else if (strcmp(command, "CREATEFOLDER") == 0) {
        handle_createfolder(ns_socket_fd, username, args);
    } else if (strcmp(command, "MOVE") == 0) {
        handle_move(ns_socket_fd, username, args);
    } else if (strcmp(command, "VIEWFOLDER") == 0) {
        handle_viewfolder(ns_socket_fd, username, args);
    } else if (strcmp(command, "LISTFOLDERS") == 0) {
        handle_listfolders(ns_socket_fd, username, args);
    } else if (strcmp(command, "INFO") == 0) {
        handle_info(ns_socket_fd, username, args);
    } else if (strcmp(command, "ADDACCESS") == 0) {
        handle_addaccess(ns_socket_fd, username, args);
    } else if (strcmp(command, "REMACCESS") == 0) {
        handle_remaccess(ns_socket_fd, username, args);
    } else if (strcmp(command, "EXEC") == 0) {
        handle_exec(ns_socket_fd, username, args);
    } else if (strcmp(command, "CHECKPOINT") == 0) {
        handle_checkpoint(ns_socket_fd, username, args);
    } else if (strcmp(command, "LISTCHECKPOINTS") == 0) {
        handle_listcheckpoints(ns_socket_fd, username, args);
    } else if (strcmp(command, "VIEWCHECKPOINT") == 0) {
        handle_viewcheckpoint(ns_socket_fd, username, args);
    } else if (strcmp(command, "REVERT") == 0) { // reusing name but maps to REVERTCHECKPOINT
        handle_revertcheckpoint(ns_socket_fd, username, args);
    } else if (strcmp(command, "READ") == 0) {
        handle_read(ns_socket_fd, username, args);
    } else if (strcmp(command, "WRITE") == 0) {
        handle_write(ns_socket_fd, username, args);
    } else if (strcmp(command, "STREAM") == 0) {
        handle_stream(ns_socket_fd, username, args);
    } else if (strcmp(command, "UNDO") == 0) {
        handle_undo(ns_socket_fd, username, args);
    } else if (strcmp(command, "REQUESTACCESS") == 0) {
        handle_requestaccess(ns_socket_fd, username, args);
    } else if (strcmp(command, "LISTREQUESTS") == 0) {
        handle_listrequests(ns_socket_fd, username, args);
    } else if (strcmp(command, "RESPONDREQUEST") == 0) {
        handle_respondrequest(ns_socket_fd, username, args);
    } else {
        fprintf(stderr, "ERROR: Unknown command '%s'\n", command);
    }
}

void handle_createfolder(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) { fprintf(stderr, "Usage: CREATEFOLDER <path>\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_CREATEFOLDER %s %s\n", username, args[0]);
    send_line(ns_socket_fd, req);
    recv_one_response(ns_socket_fd);
}

void handle_move(int ns_socket_fd, char* username, char** args) {
    if (!args[0] || !args[1]) { fprintf(stderr, "Usage: MOVE <filename> <folder>\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_MOVE %s %s %s\n", username, args[0], args[1]);
    send_line(ns_socket_fd, req);
    recv_one_response(ns_socket_fd);
}

void handle_viewfolder(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) { fprintf(stderr, "Usage: VIEWFOLDER <folder> [-l|-a|-al]\n"); return; }
    const char* folder = args[0];
    const char* flag = args[1] ? args[1] : "NULL";
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_VIEWFOLDER %s %s %s\n", username, folder, flag);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_VIEWFOLDER.\n");
        return;
    }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_listfolders(int ns_socket_fd, char* username, char** args) {
    const char* flag = args[0] ? args[0] : "NULL"; // allow -a or -l later
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_LISTFOLDERS %s %s\n", username, flag);
    if (send_line(ns_socket_fd, req) < 0) {
        fprintf(stderr, "ERROR: Failed to send REQ_LISTFOLDERS.\n");
        return;
    }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_checkpoint(int ns_socket_fd, char* username, char** args) {
    if (!args[0] || !args[1]) { fprintf(stderr, "Usage: CHECKPOINT <filename> <tag>\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_CHECKPOINT %s %s %s\n", username, args[0], args[1]);
    if (send_line(ns_socket_fd, req) < 0) { fprintf(stderr, "ERROR: Failed to send REQ_CHECKPOINT.\n"); return; }
    recv_one_response(ns_socket_fd);
}

void handle_listcheckpoints(int ns_socket_fd, char* username, char** args) {
    if (!args[0]) { fprintf(stderr, "Usage: LISTCHECKPOINTS <filename>\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_LISTCHECKPOINTS %s %s\n", username, args[0]);
    if (send_line(ns_socket_fd, req) < 0) { fprintf(stderr, "ERROR: Failed to send REQ_LISTCHECKPOINTS.\n"); return; }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_viewcheckpoint(int ns_socket_fd, char* username, char** args) {
    if (!args[0] || !args[1]) { fprintf(stderr, "Usage: VIEWCHECKPOINT <filename> <tag>\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_VIEWCHECKPOINT %s %s %s\n", username, args[0], args[1]);
    if (send_line(ns_socket_fd, req) < 0) { fprintf(stderr, "ERROR: Failed to send REQ_VIEWCHECKPOINT.\n"); return; }
    print_until_end_marker_initial(ns_socket_fd);
}

void handle_revertcheckpoint(int ns_socket_fd, char* username, char** args) {
    if (!args[0] || !args[1]) { fprintf(stderr, "Usage: REVERT <filename> <tag>\n"); return; }
    char req[BUF_CMD]; snprintf(req, sizeof(req), "REQ_REVERTCHECKPOINT %s %s %s\n", username, args[0], args[1]);
    if (send_line(ns_socket_fd, req) < 0) { fprintf(stderr, "ERROR: Failed to send REQ_REVERTCHECKPOINT.\n"); return; }
    recv_one_response(ns_socket_fd);
}
/* Parse command line with quote support (both " and ') */
static int parse_command_line(char* line, char** command, char* args[10]) {
    char* p = line;
    int idx = 0;
    int is_command = 1;
    
    // Skip leading whitespace
    while (*p && (*p == ' ' || *p == '\t')) p++;
    
    while (*p && idx < 10) {
        // Skip whitespace between tokens
        while (*p && (*p == ' ' || *p == '\t')) p++;
        if (!*p) break;
        
        char* token_start = p;
        char quote = 0;
        
        // Check if token starts with quote
        if (*p == '"' || *p == '\'') {
            quote = *p;
            p++;
            token_start = p;
            // Find closing quote
            while (*p && *p != quote) p++;
            if (*p == quote) {
                *p = '\0'; // Terminate the token
                p++;
            }
        } else {
            // Regular token - read until space or newline
            while (*p && *p != ' ' && *p != '\t' && *p != '\n') p++;
            if (*p) {
                *p = '\0';
                p++;
            }
        }
        
        if (is_command) {
            *command = token_start;
            is_command = 0;
        } else {
            args[idx++] = token_start;
        }
    }
    
    args[idx] = NULL;
    return idx;
}

void run_shell(int ns_socket_fd, char* username) {
    char line[BUF_CMD];
    while (1) {
        printf("%s@docs++ > ", username);
        fflush(stdout);
        if (!fgets(line, sizeof(line), stdin)) {
            // EOF
            break;
        }
        
        char* command = NULL;
        char* args[10];
        parse_command_line(line, &command, args);
        
        if (!command || strlen(command) == 0) continue; // empty input
        if (strcmp(command, "exit") == 0) break;
        
        handle_command(ns_socket_fd, username, command, args);
    }
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        fprintf(stderr, "Usage: ./client <ns_ip> <ns_port>\n");
        return EXIT_FAILURE;
    }

    char username[128];
    printf("Enter username: ");
    fflush(stdout);
    if (!fgets(username, sizeof(username), stdin)) {
        fprintf(stderr, "ERROR: Failed to read username.\n");
        return EXIT_FAILURE;
    }
    strip_newline(username);

    char* ns_ip = argv[1];
    int ns_port = atoi(argv[2]);

    int nsfd = connect_to_server(ns_ip, ns_port);
    if (nsfd < 0) {
        fprintf(stderr, "ERROR: Could not connect to Name Server.\n");
        return EXIT_FAILURE;
    }

    char reg[BUF_CMD];
    snprintf(reg, sizeof(reg), "REGISTER %s\n", username);
    if (send_line(nsfd, reg) < 0) {
        fprintf(stderr, "ERROR: Failed to send REGISTER.\n");
        close(nsfd);
        return EXIT_FAILURE;
    }

    // Read and display initial ACK from Name Server to avoid mixing it with the first command's response
    char init_resp[BUF_RESP + 1];
    ssize_t rn = recv(nsfd, init_resp, BUF_RESP, 0);
    if (rn > 0) {
        init_resp[rn] = '\0';
        fputs(init_resp, stdout);
    }

    run_shell(nsfd, username);

    printf("Disconnecting...\n");
    close(nsfd);
    return EXIT_SUCCESS;
}
