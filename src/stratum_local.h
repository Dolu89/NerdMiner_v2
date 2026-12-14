// Stratum Local client glue for NerdMiner.
//
// Selected when the pool URL is written as stratum-local://host (port in the
// usual port field, 3332 by default for sl-server). Plain host names keep
// using Stratum V1. Protocol: https://github.com/mutatrum/stratum-local,
// spec v0.3.0 (same wire format as v0.2.0, not compatible with v0.1.0 servers).
//
// The BTC address field keeps its usual "address.worker" meaning: the address
// becomes the payout output this miner adds to the coinbase it hashes, the
// optional ".worker" suffix becomes the worker name shown by the server.

#ifndef STRATUM_LOCAL_GLUE_H
#define STRATUM_LOCAL_GLUE_H

#include <Arduino.h>
#include <WiFi.h>

#include "mining.h"

#define STRATUM_LOCAL_SCHEME "stratum-local://"
#define STRATUM_LOCAL_DEFAULT_PORT 3332

bool sl_is_pool_url(const String& url);
// Host part of a pool URL (scheme, credentials and path removed).
String sl_pool_host(const String& url);

struct SlShareResult {
    uint8_t share_id;
    uint16_t status;        // 0 accepted, 1 stale, 2 rejected
    bool block_found;
    double difficulty;      // difficulty the submitted hash reached
    bool is32bit;
};

enum {
    SL_EVENT_NONE = 0,
    SL_EVENT_NEW_JOB = 1,   // call sl_fill_miner_data() and restart hashing
    SL_EVENT_TARGET = 2,    // pool difficulty changed
    SL_EVENT_STOP = 4,      // job refused: stop hashing until the next one
    SL_EVENT_ERROR = 8,     // protocol error: drop the connection
};

enum SlHandshake {
    SL_HS_OK = 0,
    SL_HS_FAILED,           // I/O error, timeout or malformed reply: retry later
    SL_HS_REJECTED,         // RegisterStatus.rejected (server full...): back off, then retry
    SL_HS_UNAUTHORIZED,     // RegisterStatus.unauthorized: never retry with the same settings
    SL_HS_WRONG_NETWORK,    // server mines another chain than the payout address belongs to
};

// Forget the session state (call after every disconnect).
void sl_reset(void);

// Enables TCP keepalive on the fresh connection, sends RegisterRequest and
// waits for RegisterResponse.
SlHandshake sl_handshake(WiFiClient& client, const char* btc_wallet, uint64_t nominal_hashrate);

// Reads whatever the server sent. Returns a mask of SL_EVENT_* flags.
// Share verdicts are delivered through on_share.
int sl_poll(WiFiClient& client, double* pool_difficulty, void (*on_share)(const SlShareResult&));

// Writes the current job's 80-byte header and network target into m.
void sl_fill_miner_data(miner_data* m);

// Exact check of a hash against the session target (avoids low-diff rejects).
bool sl_hash_meets_target(const uint8_t hash[32]);

// Submits a share for the current job, tagged with the active target id.
bool sl_submit(WiFiClient& client, uint32_t nonce, const uint8_t hash[32], double difficulty);

#endif
