// Stratum Local client glue for NerdMiner (see stratum_local.h).

#include "stratum_local.h"

#include <slc.h>
#include <string.h>

#include "version.h"

namespace {

// 16 KiB receive buffer: default jobs are ~1 KiB, micro-pool templates with
// dozens of payout outputs still fit. Larger frames drop the connection.
uint8_t s_rx[16384];
slc::FrameReader s_reader(s_rx, sizeof(s_rx));
slc::Work s_work;
slc::MinerConfig s_cfg;
uint8_t s_tx[512];
uint8_t s_en1[8];
uint8_t s_en1_len = 0;
uint8_t s_target[32];
bool s_registered = false;
bool s_have_job = false;
uint8_t s_next_share_id = 0;

struct Pending {
    double difficulty;
    bool is32bit;
};
Pending s_pending[256];

const char* const GRAFFITI = "/NerdMiner/";

void blob_to_cstr(const slc::Blob& b, char* out, size_t cap) {
    size_t n = b.len < cap - 1 ? b.len : cap - 1;
    memcpy(out, b.data, n);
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

int on_job(const slc::MiningJob& job) {
    slc::PrepareResult r = slc::prepare_work(job, s_en1, s_en1_len, s_cfg, &s_work);
    if (r != slc::PREPARE_OK) {
        Serial.printf("[SL] job %u refused: %s\n", job.job_id, slc::prepare_result_str(r));
        if (r == slc::PREPARE_NEEDS_PAYOUT)
            Serial.println("[SL] set a valid BTC address (tb1... on signet/testnet) in the configuration portal");
        s_have_job = false;
        return SL_EVENT_STOP;
    }
    s_have_job = true;
    if (s_work.payout_sats == 0)
        Serial.printf("[SL] job %u: the server keeps the whole reward (server-managed payout, nothing for your address)\n",
                      job.job_id);
    Serial.printf("[SL] job %u height %u: %.8f BTC to your address if a block is found, network diff %.6g\n",
                  job.job_id, job.height, double(s_work.payout_sats) / 1e8,
                  slc::difficulty_from_target(s_work.network_target));
    return SL_EVENT_NEW_JOB;
}

int process_frames(double* pool_difficulty, void (*on_share)(const SlShareResult&)) {
    int events = SL_EVENT_NONE;
    const uint8_t* payload;
    uint32_t len;
    int nx;
    while ((nx = s_reader.next(&payload, &len)) == 1) {
        slc::Message m;
        slc::DecodeResult r = slc::decode_message(payload, len, &m);
        if (r == slc::DECODE_OK) {
            switch (m.type) {
                case slc::MSG_SET_TARGET:
                    memcpy(s_target, m.set_target.target.data, 32);
                    *pool_difficulty = slc::difficulty_from_target(s_target);
                    Serial.printf("[SL] share difficulty %.6g\n", *pool_difficulty);
                    events |= SL_EVENT_TARGET;
                    break;
                case slc::MSG_MINING_JOB:
                    // The last job of the batch wins: a refused job invalidates
                    // an earlier accepted one (prepare_work reuses s_work).
                    if (s_registered) {
                        int r = on_job(m.mining_job);
                        events = (events & ~(SL_EVENT_NEW_JOB | SL_EVENT_STOP)) | r;
                    }
                    break;
                case slc::MSG_SHARE_RESPONSE: {
                    const slc::ShareResponse& sr = m.share_response;
                    SlShareResult res;
                    res.share_id = sr.share_id;
                    res.status = sr.status;
                    res.block_found = sr.block_found;
                    res.difficulty = s_pending[sr.share_id].difficulty;
                    res.is32bit = s_pending[sr.share_id].is32bit;
                    if (sr.status != slc::SHARE_ACCEPTED) {
                        char reason[64];
                        blob_to_cstr(sr.reason, reason, sizeof(reason));
                        Serial.printf("[SL] share %u %s (%s)\n", sr.share_id, slc::share_status_str(sr.status), reason);
                    }
                    if (sr.block_found) Serial.println("[SL] *** BLOCK FOUND! ***");
                    if (on_share) on_share(res);
                    break;
                }
                default:
                    break;  // RegisterResponse after the handshake: ignore
            }
        } else if (r != slc::DECODE_UNKNOWN_TYPE) {  // unknown future messages are ignored
            Serial.printf("[SL] bad frame from server: %s\n", slc::decode_result_str(r));
            return events | SL_EVENT_ERROR;
        }
        s_reader.consume();
    }
    if (nx < 0) {
        Serial.println("[SL] frame larger than the receive buffer");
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
    s_en1_len = 0;
    slc::target_from_nbits(0x1d00ffff, s_target);
}

bool sl_handshake(WiFiClient& client, const char* btc_wallet, uint64_t nominal_hashrate) {
    sl_reset();

    char address[80], worker[48];
    split_wallet(btc_wallet, address, sizeof(address), worker, sizeof(worker));
    memset(&s_cfg, 0, sizeof(s_cfg));
    slc::AddrNet net = slc::ADDR_INVALID;
    s_cfg.payout_script_len =
        uint8_t(slc::address_to_script(address, s_cfg.payout_script, sizeof(s_cfg.payout_script), &net));
    if (s_cfg.payout_script_len == 0)
        Serial.printf("[SL] '%s' is not a valid Bitcoin address: jobs paying the miner will be refused\n", address);
    s_cfg.graffiti_len = uint8_t(strlen(GRAFFITI));
    memcpy(s_cfg.graffiti, GRAFFITI, s_cfg.graffiti_len);

    char agent[64];
    snprintf(agent, sizeof(agent), "NerdMiner/%s (ESP32; Stratum Local)", CURRENT_VERSION);
    size_t n = slc::encode_register_request(s_tx, sizeof(s_tx), worker, agent, nominal_hashrate);
    if (n == 0 || client.write(s_tx, n) != n) return false;
    Serial.printf("[SL] registering worker '%s', payout %s\n", worker, address);

    uint32_t start = millis();
    while (millis() - start < 10000) {
        if (!client.connected()) return false;
        read_into_reader(client);
        const uint8_t* payload;
        uint32_t len;
        int nx = s_reader.next(&payload, &len);
        if (nx < 0) return false;
        if (nx == 0) {
            vTaskDelay(10 / portTICK_PERIOD_MS);
            continue;
        }
        slc::Message m;
        slc::DecodeResult r = slc::decode_message(payload, len, &m);
        if (r != slc::DECODE_OK || m.type != slc::MSG_REGISTER_RESPONSE) {
            s_reader.consume();  // nothing else is expected before the response
            continue;
        }
        const slc::RegisterResponse& rr = m.register_response;
        if (rr.status != slc::REG_ACCEPTED) {
            char reason[64];
            blob_to_cstr(rr.reject_reason, reason, sizeof(reason));
            Serial.printf("[SL] registration refused: %s\n", reason);
            s_reader.consume();
            return false;
        }
        s_en1_len = uint8_t(rr.session_extranonce.len);
        memcpy(s_en1, rr.session_extranonce.data, s_en1_len);
        char server[48];
        blob_to_cstr(rr.server_agent, server, sizeof(server));
        Serial.printf("[SL] registered with %s (network magic 0x%08x)\n", server, (unsigned)rr.network_magic);
        s_reader.consume();  // SetTarget and MiningJob may already follow in the buffer
        s_registered = true;
        return true;
    }
    Serial.println("[SL] no RegisterResponse within 10 s");
    return false;
}

int sl_poll(WiFiClient& client, double* pool_difficulty, void (*on_share)(const SlShareResult&)) {
    int events = process_frames(pool_difficulty, on_share);
    while (!(events & SL_EVENT_ERROR) && client.available() > 0) {
        if (read_into_reader(client) <= 0) break;
        events |= process_frames(pool_difficulty, on_share);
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
    if (!s_have_job) return false;
    uint8_t id = s_next_share_id++;
    size_t n = slc::work_encode_share(s_work, 0, nonce, id, s_tx, sizeof(s_tx));
    if (n == 0) return false;
    s_pending[id].difficulty = difficulty;
    s_pending[id].is32bit = hash[29] == 0 && hash[28] == 0;
    if (slc::hash_meets_target(hash, s_work.network_target))
        Serial.println("[SL] this share also meets the network target: block candidate!");
    return client.write(s_tx, n) == n;
}
