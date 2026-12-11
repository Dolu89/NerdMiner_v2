// Stratum Local client glue for NerdMiner (see stratum_local.h).
// Section numbers below refer to the Stratum Local specification v0.2.0.

#include "stratum_local.h"

#include <lwip/sockets.h>
#include <slc.h>
#include <string.h>

#include "version.h"

namespace {

// 16 KiB receive buffer (this client's RX_MAX): default jobs are ~1 KiB,
// micro-pool templates with dozens of payout outputs still fit. A larger
// message closes the connection (section 1.1).
alignas(8) uint8_t s_rx[16384];
slc::FrameReader s_reader(s_rx, sizeof(s_rx));
slc::Work s_work;
slc::MinerConfig s_cfg;
uint8_t s_tx[512];
uint8_t s_en1[8];
uint8_t s_en1_len = 0;
uint8_t s_target[32];        // active share target
uint8_t s_target_id = 0;     // its SetTarget.targetId (0: default target)
bool s_need_target = false;  // nominalHashRate > 0: hash only after a SetTarget
bool s_have_target = false;
bool s_registered = false;
bool s_have_job = false;
bool s_job_waiting = false;  // job prepared, hashing deferred until SetTarget
uint8_t s_next_share_id = 0;

// Shares awaiting their ShareResponse, indexed by shareId.
struct Pending {
    double difficulty;
    bool is32bit;
    bool in_flight;
};
Pending s_pending[256];
unsigned s_in_flight = 0;
const unsigned MAX_IN_FLIGHT = 16;  // section 2.3 recommendation

const char* const GRAFFITI = "/NerdMiner/";

// Server-provided text, for the log: truncated, control characters masked.
void blob_to_cstr(const slc::Blob& b, char* out, size_t cap) {
    size_t n = b.len < cap - 1 ? b.len : cap - 1;
    for (size_t i = 0; i < n; ++i) {
        uint8_t c = b.data[i];
        out[i] = (c < 0x20 || c == 0x7f) ? '?' : char(c);
    }
    out[n] = 0;
}

// "address.worker" -> address, worker (NerdMiner's usual convention).
void split_wallet(const char* wallet, char* address, size_t acap, char* worker, size_t wcap) {
    const char* dot = strchr(wallet, '.');
    size_t alen = dot ? size_t(dot - wallet) : strlen(wallet);
    if (alen >= acap) alen = acap - 1;
    memcpy(address, wallet, alen);
    address[alen] = 0;
    if (dot && dot[1]) {
        strncpy(worker, dot + 1, wcap - 1);
        worker[wcap - 1] = 0;
    } else {
        snprintf(worker, wcap, "nerdminer-%06lx", (unsigned long)(ESP.getEfuseMac() & 0xFFFFFF));
    }
}

// Section 1.1: SO_KEEPALIVE with the recommended lwIP values (idle 60 s, then
// 3 probes 10 s apart), so a vanished server is noticed within ~90 s.
void enable_keepalive(WiFiClient& client) {
    int on = 1, idle = 60, intvl = 10, cnt = 3;
    if (client.setSocketOption(SOL_SOCKET, SO_KEEPALIVE, &on, sizeof(on)) < 0 ||
        client.setSocketOption(IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle)) < 0 ||
        client.setSocketOption(IPPROTO_TCP, TCP_KEEPINTVL, &intvl, sizeof(intvl)) < 0 ||
        client.setSocketOption(IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof(cnt)) < 0)
        Serial.println("[SL] could not enable TCP keepalive");
}

// Section 2.1: networkMagic must match the configured chain. NerdMiner has no
// chain setting, so the payout address stands for it: a mainnet address only
// on mainnet, a test-network address (tb1, bcrt1, m, n, 2) anywhere else.
// Without a valid address there is nothing to compare.
bool network_matches(uint32_t magic, slc::AddrNet addr_net) {
    if (addr_net == slc::ADDR_INVALID) return true;
    if (addr_net == slc::ADDR_REGTEST) return magic == slc::MAGIC_REGTEST;
    return (magic == slc::MAGIC_MAINNET) == (addr_net == slc::ADDR_MAINNET);
}

int read_into_reader(WiFiClient& client) {
    int total = 0;
    while (client.available() > 0 && s_reader.space() > 0) {
        size_t want = size_t(client.available());
        if (want > s_reader.space()) want = s_reader.space();
        int n = client.read(s_reader.write_ptr(), want);
        if (n <= 0) break;
        s_reader.commit(size_t(n));
        total += n;
    }
    return total;
}

void log_frame_error(int status) {
    if (status == slc::FRAME_TOO_BIG)
        Serial.printf("[SL] message larger than the %u-byte receive buffer: closing the connection\n",
                      unsigned(sizeof(s_rx)));
    else
        Serial.println("[SL] invalid message header (server older than spec v0.2.0?): closing the connection");
}

int on_job(const slc::MiningJob& job) {
    slc::PrepareResult r = slc::prepare_work(job, s_en1, s_en1_len, s_cfg, &s_work);
    if (r != slc::PREPARE_OK) {
        Serial.printf("[SL] job %u refused: %s\n", job.job_id, slc::prepare_result_str(r));
        if (r == slc::PREPARE_NEEDS_PAYOUT)
            Serial.println("[SL] set a valid BTC address (tb1... on signet/testnet) in the configuration portal");
        s_have_job = false;
        s_job_waiting = false;
        return SL_EVENT_STOP;
    }
    s_have_job = true;
    if (s_work.payout_sats == 0)
        Serial.printf("[SL] job %u: the server keeps the whole reward (server-managed payout, nothing for your address)\n",
                      job.job_id);
    Serial.printf("[SL] job %u height %u: %.8f BTC to your address if a block is found, network diff %.6g\n",
                  job.job_id, job.height, double(s_work.payout_sats) / 1e8,
                  slc::difficulty_from_target(s_work.network_target));
    if (s_need_target && !s_have_target) {
        // Section 2.1: with nominalHashRate > 0, hash only once both the
        // SetTarget and the MiningJob have arrived.
        Serial.println("[SL] waiting for the server's SetTarget before hashing");
        s_job_waiting = true;
        return SL_EVENT_NONE;
    }
    return SL_EVENT_NEW_JOB;
}

// Section 5: a SetTarget applies at once, independently of jobs; every share
// checked from now on carries its targetId.
void on_target(const slc::SetTarget& t, double* pool_difficulty) {
    memcpy(s_target, t.target.data, 32);
    s_target_id = t.target_id;
    s_have_target = true;
    *pool_difficulty = slc::difficulty_from_target(s_target);
    Serial.printf("[SL] share difficulty %.6g (target id %u)\n", *pool_difficulty, s_target_id);
}

void on_share_response(const slc::ShareResponse& sr, void (*on_share)(const SlShareResult&)) {
    Pending& p = s_pending[sr.share_id];
    if (!p.in_flight) {
        Serial.printf("[SL] response for unknown share %u ignored\n", sr.share_id);
        return;
    }
    p.in_flight = false;
    --s_in_flight;
    if (sr.status != slc::SHARE_ACCEPTED) {
        char reason[129];
        blob_to_cstr(sr.reason, reason, sizeof(reason));
        Serial.printf("[SL] share %u %s (%s)\n", sr.share_id, slc::share_status_str(sr.status), reason);
    }
    if (sr.block_found) Serial.println("[SL] *** BLOCK FOUND! ***");
    if (on_share) {
        SlShareResult res;
        res.share_id = sr.share_id;
        res.status = sr.status;
        res.block_found = sr.block_found;
        res.difficulty = p.difficulty;
        res.is32bit = p.is32bit;
        on_share(res);
    }
}

int process_frames(double* pool_difficulty, void (*on_share)(const SlShareResult&)) {
    int events = SL_EVENT_NONE;
    const uint8_t* frame;
    uint32_t len;
    int status;
    while ((status = s_reader.next(&frame, &len)) == slc::FRAME_READY) {
        slc::Message m;
        slc::DecodeResult r = slc::decode_message(frame, len, &m);
        if (r == slc::DECODE_OK) {
            switch (m.type) {
                case slc::MSG_SET_TARGET:
                    on_target(m.set_target, pool_difficulty);
                    events |= SL_EVENT_TARGET;
                    if (s_job_waiting) {
                        s_job_waiting = false;
                        events = (events & ~SL_EVENT_STOP) | SL_EVENT_NEW_JOB;
                    }
                    break;
                case slc::MSG_MINING_JOB:
                    // The last job of the batch wins: a refused job invalidates
                    // an earlier accepted one (prepare_work reuses s_work).
                    if (s_registered) {
                        int jr = on_job(m.mining_job);
                        events = (events & ~(SL_EVENT_NEW_JOB | SL_EVENT_STOP)) | jr;
                    }
                    break;
                case slc::MSG_SHARE_RESPONSE:
                    on_share_response(m.share_response, on_share);
                    break;
                default:
                    break;  // RegisterResponse after the handshake: ignore
            }
        } else if (r != slc::DECODE_UNKNOWN_TYPE) {  // unknown message types are ignored (section 1.2)
            Serial.printf("[SL] malformed message from server (%s): closing the connection\n",
                          slc::decode_result_str(r));
            return events | SL_EVENT_ERROR;
        }
        s_reader.consume();
    }
    if (status != slc::FRAME_NEED_MORE) {
        log_frame_error(status);
        events |= SL_EVENT_ERROR;
    }
    return events;
}

}  // namespace

bool sl_is_pool_url(const String& url) {
    return url.length() > strlen(STRATUM_LOCAL_SCHEME) &&
           url.substring(0, strlen(STRATUM_LOCAL_SCHEME)).equalsIgnoreCase(STRATUM_LOCAL_SCHEME);
}

String sl_pool_host(const String& url) {
    String host = url;
    int scheme = host.indexOf("://");
    if (scheme >= 0) host = host.substring(scheme + 3);
    int at = host.indexOf('@');
    if (at >= 0) host = host.substring(at + 1);
    int slash = host.indexOf('/');
    if (slash >= 0) host = host.substring(0, slash);
    int colon = host.lastIndexOf(':');
    if (colon >= 0) host = host.substring(0, colon);
    return host;
}

void sl_reset(void) {
    s_reader.reset();
    s_registered = false;
    s_have_job = false;
    s_job_waiting = false;
    s_have_target = false;
    s_en1_len = 0;
    // Default target (difficulty 1, targetId 0) until the first SetTarget.
    slc::target_from_nbits(0x1d00ffff, s_target);
    s_target_id = 0;
    memset(s_pending, 0, sizeof(s_pending));
    s_in_flight = 0;
}

SlHandshake sl_handshake(WiFiClient& client, const char* btc_wallet, uint64_t nominal_hashrate) {
    sl_reset();
    enable_keepalive(client);

    char address[80], worker[48];
    split_wallet(btc_wallet, address, sizeof(address), worker, sizeof(worker));
    memset(&s_cfg, 0, sizeof(s_cfg));
    slc::AddrNet net = slc::ADDR_INVALID;
    s_cfg.payout_script_len =
        uint8_t(slc::address_to_script(address, s_cfg.payout_script, sizeof(s_cfg.payout_script), &net));
    if (s_cfg.payout_script_len == 0) {
        net = slc::ADDR_INVALID;
        Serial.printf("[SL] '%s' is not a valid Bitcoin address: jobs paying the miner will be refused\n", address);
    }
    s_cfg.graffiti_len = uint8_t(strlen(GRAFFITI));
    memcpy(s_cfg.graffiti, GRAFFITI, s_cfg.graffiti_len);
    s_need_target = nominal_hashrate > 0;

    char agent[64];
    snprintf(agent, sizeof(agent), "NerdMiner/%s (ESP32; Stratum Local %s)", CURRENT_VERSION, SLC_VERSION);
    size_t n = slc::encode_register_request(s_tx, sizeof(s_tx), worker, agent, nominal_hashrate);
    if (n == 0 || client.write(s_tx, n) != n) {
        Serial.println("[SL] could not send RegisterRequest");
        return SL_HS_FAILED;
    }
    Serial.printf("[SL] registering worker '%s', payout %s\n", worker, address);

    uint32_t start = millis();
    while (millis() - start < 10000) {
        read_into_reader(client);
        const uint8_t* frame;
        uint32_t len;
        int status = s_reader.next(&frame, &len);
        if (status == slc::FRAME_NEED_MORE) {
            if (client.available() <= 0 && !client.connected()) {
                Serial.println("[SL] server closed the connection without answering (servers older than spec v0.2.0 do)");
                return SL_HS_FAILED;
            }
            vTaskDelay(10 / portTICK_PERIOD_MS);
            continue;
        }
        if (status != slc::FRAME_READY) {
            log_frame_error(status);
            return SL_HS_FAILED;
        }
        slc::Message m;
        slc::DecodeResult r = slc::decode_message(frame, len, &m);
        if (r == slc::DECODE_UNKNOWN_TYPE) {  // newer message type: ignore it
            s_reader.consume();
            continue;
        }
        if (r != slc::DECODE_OK || m.type != slc::MSG_REGISTER_RESPONSE) {
            Serial.printf("[SL] expected a RegisterResponse, got %s\n",
                          r != slc::DECODE_OK ? slc::decode_result_str(r) : "another message");
            return SL_HS_FAILED;
        }
        const slc::RegisterResponse& rr = m.register_response;
        char text[129];
        if (rr.status != slc::REG_ACCEPTED) {
            blob_to_cstr(rr.reject_reason, text, sizeof(text));
            if (rr.status == slc::REG_UNAUTHORIZED) {
                Serial.printf("[SL] registration unauthorized (%s)\n", text);
                return SL_HS_UNAUTHORIZED;
            }
            Serial.printf("[SL] registration rejected (%s)\n", text);
            return SL_HS_REJECTED;
        }
        const char* chain = slc::network_name(rr.network_magic);
        blob_to_cstr(rr.server_agent, text, sizeof(text));
        Serial.printf("[SL] registered with %s, network %s (magic 0x%08x)\n", text, chain,
                      (unsigned)rr.network_magic);
        if (!network_matches(rr.network_magic, net)) {
            Serial.printf("[SL] %s is a %s address but the server's network is %s: not mining\n", address,
                          net == slc::ADDR_MAINNET ? "mainnet" : "test-network", chain);
            return SL_HS_WRONG_NETWORK;
        }
        s_en1_len = uint8_t(rr.session_extranonce.len);
        memcpy(s_en1, rr.session_extranonce.data, s_en1_len);
        s_reader.consume();  // SetTarget and MiningJob may already follow in the buffer
        s_registered = true;
        return SL_HS_OK;
    }
    Serial.println("[SL] no RegisterResponse within 10 s");
    return SL_HS_FAILED;
}

int sl_poll(WiFiClient& client, double* pool_difficulty, void (*on_share)(const SlShareResult&)) {
    int events = process_frames(pool_difficulty, on_share);
    while (!(events & SL_EVENT_ERROR) && client.available() > 0) {
        if (read_into_reader(client) <= 0) break;
        int next = process_frames(pool_difficulty, on_share);
        // Keep last-job-wins semantics across separate TCP reads.
        if (next & (SL_EVENT_NEW_JOB | SL_EVENT_STOP))
            events &= ~(SL_EVENT_NEW_JOB | SL_EVENT_STOP);
        events |= next;
    }
    return events;
}

void sl_fill_miner_data(miner_data* m) {
    uint8_t header[80];
    slc::work_header(s_work, 0, header);
    memcpy(m->bytearray_blockheader, header, 80);
    memcpy(m->merkle_result, header + 36, 32);
    memcpy(m->bytearray_target, s_work.network_target, 32);
    memcpy(m->bytearray_pooltarget, s_target, 32);
}

bool sl_hash_meets_target(const uint8_t hash[32]) { return slc::hash_meets_target(hash, s_target); }

bool sl_submit(WiFiClient& client, uint32_t nonce, const uint8_t hash[32], double difficulty) {
    if (!s_have_job || s_job_waiting) return false;
    bool block = slc::hash_meets_target(hash, s_work.network_target);
    // Section 2.3: a shareId is never reused while its response is
    // outstanding. Regular shares stop at 16 in flight; a block candidate may
    // take any free id.
    if (s_in_flight >= (block ? 256u : MAX_IN_FLIGHT)) {
        Serial.printf("[SL] %u shares await a response: share dropped\n", s_in_flight);
        return false;
    }
    uint8_t id = s_next_share_id;
    while (s_pending[id].in_flight) ++id;
    size_t n = slc::work_encode_share(s_work, 0, nonce, id, s_target_id, s_tx, sizeof(s_tx));
    if (n == 0) return false;
    if (client.write(s_tx, n) != n) {
        // A failed or partial write leaves the binary frame stream desynced;
        // close the socket so the main loop reconnects cleanly.
        Serial.println("[SL] failed to write SubmitShare: closing the connection");
        client.stop();
        return false;
    }
    s_next_share_id = uint8_t(id + 1);
    s_pending[id].difficulty = difficulty;
    s_pending[id].is32bit = hash[29] == 0 && hash[28] == 0;
    s_pending[id].in_flight = true;
    ++s_in_flight;
    if (block) Serial.println("[SL] this share also meets the network target: block candidate!");
    return true;
}
