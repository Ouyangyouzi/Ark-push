//! 115 Cookie 模式上传协议所需的纯算法实现：
//! AES-128-CBC（115 私有填充）、MD5、CRC32、LZ4 块解压（115 分帧）与上传签名。
//! 算法与已公开的 p115client / p115cipher 实现保持一致，全部在本地完成，不依赖外部进程。
//! 这些函数只处理数据，不做任何 I/O，便于单元测试与复用。

use sha1::{Digest, Sha1};

/// 115 上传协议固定常量（与 p115cipher 一致）。
pub const CRC_SALT: &[u8] = b"^j>WD3Kr?J2gLFjD4W2y@";
pub const MD5_SALT: &[u8] = b"Qclm8MGWUv59TnrR0XPg";
pub const AES_PUBKEY: [u8; 30] = [
    0x1d, 0x03, 0x0e, 0x80, 0xa1, 0x78, 0xdc, 0xee, 0xce, 0xcd, 0xa3, 0x77, 0xde, 0x12, 0x8d, 0x8e,
    0xd9, 0xdd, 0xcf, 0x55, 0xae, 0x61, 0xed, 0x46, 0xea, 0x12, 0x1a, 0x1c, 0xfc, 0x81,
];
pub const AES_KEY: [u8; 16] = [
    0xfb, 0x1a, 0x19, 0xd6, 0x52, 0xf5, 0xaa, 0xf7, 0xbc, 0x65, 0x1d, 0x0f, 0x69, 0xbf, 0x42, 0x2f,
];
pub const AES_IV: [u8; 16] = [
    0x69, 0xbf, 0x42, 0x2f, 0x49, 0x96, 0x05, 0x50, 0xa0, 0xad, 0x44, 0xec, 0x34, 0x46, 0xcb, 0x4c,
];
pub const APP_VERSION: &str = "36.2.28";
pub const UPLOAD_UA: &str = "Mozilla/5.0 115disk/36.2.28 115Browser/36.2.28 115wangpan_android/36.2.28";

pub fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub fn hex_upper(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02X}"));
    }
    out
}

pub fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h = Sha1::new();
    h.update(data);
    let out = h.finalize();
    let mut buf = [0u8; 20];
    buf.copy_from_slice(&out);
    buf
}

pub fn sha1_hex_upper(data: &[u8]) -> String {
    hex_upper(&sha1_digest(data))
}

// ------------------------------------------------------------------ CRC32 (IEEE)

pub fn crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

// ------------------------------------------------------------------ MD5 (RFC 1321)

pub fn md5_digest(data: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    let k: Vec<u32> = (0..64)
        .map(|i| (((i as f64 + 1.0).sin().abs()) * 4_294_967_296.0) as u32)
        .collect();
    let mut a0: u32 = 0x6745_2301;
    let mut b0: u32 = 0xefcd_ab89;
    let mut c0: u32 = 0x98ba_dcfe;
    let mut d0: u32 = 0x1032_5476;

    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = if i < 16 {
                ((b & c) | (!b & d), i)
            } else if i < 32 {
                ((d & b) | (!d & c), (5 * i + 1) % 16)
            } else if i < 48 {
                (b ^ c ^ d, (3 * i + 5) % 16)
            } else {
                (c ^ (b | !d), (7 * i) % 16)
            };
            let tmp = d;
            d = c;
            c = b;
            let sum = a.wrapping_add(f).wrapping_add(k[i]).wrapping_add(m[g]);
            b = b.wrapping_add(sum.rotate_left(S[i]));
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

pub fn md5_hex(data: &[u8]) -> String {
    hex_lower(&md5_digest(data))
}

// ------------------------------------------------------------------ AES-128

fn gf_mul(mut a: u8, mut b: u8) -> u8 {
    let mut p = 0u8;
    for _ in 0..8 {
        if b & 1 != 0 {
            p ^= a;
        }
        let hi = a & 0x80;
        a <<= 1;
        if hi != 0 {
            a ^= 0x1b;
        }
        b >>= 1;
    }
    p
}

fn gf_pow(mut a: u8, mut e: u8) -> u8 {
    let mut r = 1u8;
    while e > 0 {
        if e & 1 != 0 {
            r = gf_mul(r, a);
        }
        a = gf_mul(a, a);
        e >>= 1;
    }
    r
}

fn gf_inv(a: u8) -> u8 {
    if a == 0 {
        0
    } else {
        gf_pow(a, 254)
    }
}

fn build_sboxes() -> ([u8; 256], [u8; 256]) {
    let mut sbox = [0u8; 256];
    for i in 0..256 {
        let x = gf_inv(i as u8);
        let s = x
            ^ x.rotate_left(1)
            ^ x.rotate_left(2)
            ^ x.rotate_left(3)
            ^ x.rotate_left(4)
            ^ 0x63;
        sbox[i] = s;
    }
    let mut inv = [0u8; 256];
    for i in 0..256 {
        inv[sbox[i] as usize] = i as u8;
    }
    (sbox, inv)
}

fn sboxes() -> &'static ([u8; 256], [u8; 256]) {
    use std::sync::OnceLock;
    static SB: OnceLock<([u8; 256], [u8; 256])> = OnceLock::new();
    SB.get_or_init(build_sboxes)
}

fn expand_key(key: &[u8; 16]) -> [[u8; 16]; 11] {
    let (sbox, _) = sboxes();
    let mut w = [0u32; 44];
    for i in 0..4 {
        w[i] = u32::from_be_bytes([key[i * 4], key[i * 4 + 1], key[i * 4 + 2], key[i * 4 + 3]]);
    }
    let mut rcon: u8 = 1;
    for i in 4..44 {
        let mut t = w[i - 1];
        if i % 4 == 0 {
            let rot = t.rotate_left(8); // [a,b,c,d] -> [b,c,d,a]
            let bytes = rot.to_be_bytes();
            let sub = u32::from_be_bytes([
                sbox[bytes[0] as usize],
                sbox[bytes[1] as usize],
                sbox[bytes[2] as usize],
                sbox[bytes[3] as usize],
            ]);
            t = sub ^ ((rcon as u32) << 24);
            rcon = gf_mul(rcon, 2);
        }
        w[i] = w[i - 4] ^ t;
    }
    let mut rk = [[0u8; 16]; 11];
    for r in 0..11 {
        for c in 0..4 {
            let b = w[r * 4 + c].to_be_bytes();
            rk[r][c * 4] = b[0];
            rk[r][c * 4 + 1] = b[1];
            rk[r][c * 4 + 2] = b[2];
            rk[r][c * 4 + 3] = b[3];
        }
    }
    rk
}

fn add_round_key(state: &mut [u8; 16], rk: &[u8; 16]) {
    for i in 0..16 {
        state[i] ^= rk[i];
    }
}

fn sub_bytes(state: &mut [u8; 16], sbox: &[u8; 256]) {
    for b in state.iter_mut() {
        *b = sbox[*b as usize];
    }
}

fn shift_rows(state: &mut [u8; 16]) {
    let s = *state;
    for r in 0..4usize {
        for c in 0..4usize {
            state[c * 4 + r] = s[((c + r) % 4) * 4 + r];
        }
    }
}

fn inv_shift_rows(state: &mut [u8; 16]) {
    let s = *state;
    for r in 0..4usize {
        for c in 0..4usize {
            state[c * 4 + r] = s[((c + 4 - r) % 4) * 4 + r];
        }
    }
}

fn xtime(a: u8) -> u8 {
    let hi = a & 0x80;
    let mut r = a << 1;
    if hi != 0 {
        r ^= 0x1b;
    }
    r
}

fn mix_columns(state: &mut [u8; 16]) {
    for c in 0..4usize {
        let a0 = state[c * 4];
        let a1 = state[c * 4 + 1];
        let a2 = state[c * 4 + 2];
        let a3 = state[c * 4 + 3];
        let t = a0 ^ a1 ^ a2 ^ a3;
        state[c * 4] = a0 ^ t ^ xtime(a0 ^ a1);
        state[c * 4 + 1] = a1 ^ t ^ xtime(a1 ^ a2);
        state[c * 4 + 2] = a2 ^ t ^ xtime(a2 ^ a3);
        state[c * 4 + 3] = a3 ^ t ^ xtime(a3 ^ a0);
    }
}

fn inv_mix_columns(state: &mut [u8; 16]) {
    for c in 0..4usize {
        let mut a0 = state[c * 4];
        let mut a1 = state[c * 4 + 1];
        let mut a2 = state[c * 4 + 2];
        let mut a3 = state[c * 4 + 3];
        let u = xtime(xtime(a0 ^ a2));
        let v = xtime(xtime(a1 ^ a3));
        a0 ^= u;
        a1 ^= v;
        a2 ^= u;
        a3 ^= v;
        state[c * 4] = a0;
        state[c * 4 + 1] = a1;
        state[c * 4 + 2] = a2;
        state[c * 4 + 3] = a3;
    }
    mix_columns(state);
}

fn aes_encrypt_block(block: &mut [u8; 16], rk: &[[u8; 16]; 11]) {
    let (sbox, _) = sboxes();
    add_round_key(block, &rk[0]);
    for r in 1..10 {
        sub_bytes(block, sbox);
        shift_rows(block);
        mix_columns(block);
        add_round_key(block, &rk[r]);
    }
    sub_bytes(block, sbox);
    shift_rows(block);
    add_round_key(block, &rk[10]);
}

fn aes_decrypt_block(block: &mut [u8; 16], rk: &[[u8; 16]; 11]) {
    let (_, inv) = sboxes();
    add_round_key(block, &rk[10]);
    for r in (1..10).rev() {
        inv_shift_rows(block);
        sub_bytes(block, inv);
        add_round_key(block, &rk[r]);
        inv_mix_columns(block);
    }
    inv_shift_rows(block);
    sub_bytes(block, inv);
    add_round_key(block, &rk[0]);
}

/// 115 的 CBC 加密：仅当数据长度不是 16 的倍数时补齐，补 `n` 个值为 `n` 的字节（对齐时不再补整块）。
pub fn aes128_cbc_encrypt_115(key: &[u8; 16], iv: &[u8; 16], data: &[u8]) -> Vec<u8> {
    let rk = expand_key(key);
    let mut padded = data.to_vec();
    let rem = padded.len() % 16;
    if rem != 0 {
        let n = 16 - rem;
        padded.extend(std::iter::repeat(n as u8).take(n));
    }
    let mut out = Vec::with_capacity(padded.len());
    let mut prev = *iv;
    for chunk in padded.chunks_exact(16) {
        let mut block = [0u8; 16];
        for i in 0..16 {
            block[i] = chunk[i] ^ prev[i];
        }
        aes_encrypt_block(&mut block, &rk);
        out.extend_from_slice(&block);
        prev = block;
    }
    out
}

/// 对应 115 的解密：只解整块，再按 115 规则去除末尾补齐（0 < n < 16 且末尾 n 字节全等于 n）。
pub fn aes128_cbc_decrypt_115(key: &[u8; 16], iv: &[u8; 16], data: &[u8]) -> Vec<u8> {
    let rk = expand_key(key);
    let usable = data.len() & !15usize;
    let mut out = Vec::with_capacity(usable);
    let mut prev = *iv;
    for chunk in data[..usable].chunks_exact(16) {
        let mut block = [0u8; 16];
        block.copy_from_slice(chunk);
        let cipher_block = block;
        aes_decrypt_block(&mut block, &rk);
        for i in 0..16 {
            block[i] ^= prev[i];
        }
        out.extend_from_slice(&block);
        prev = cipher_block;
    }
    if let Some(&last) = out.last() {
        let n = last as usize;
        if n > 0 && n < 16 && out.len() >= n && out[out.len() - n..].iter().all(|&b| b == last) {
            out.truncate(out.len() - n);
        }
    }
    out
}

// ------------------------------------------------------------------ LZ4 block + 115 framing

fn lz4_block_decompress(src: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    let mut i = 0usize;
    while i < src.len() {
        let token = src[i];
        i += 1;
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                if i >= src.len() {
                    return Err("LZ4 字面量长度越界".into());
                }
                let b = src[i];
                i += 1;
                lit_len += b as usize;
                if b != 255 {
                    break;
                }
            }
        }
        if i + lit_len > src.len() {
            return Err("LZ4 字面量越界".into());
        }
        out.extend_from_slice(&src[i..i + lit_len]);
        i += lit_len;
        if i >= src.len() {
            break;
        }
        if i + 2 > src.len() {
            return Err("LZ4 偏移越界".into());
        }
        let offset = u16::from_le_bytes([src[i], src[i + 1]]) as usize;
        i += 2;
        if offset == 0 || offset > out.len() {
            return Err("LZ4 偏移非法".into());
        }
        let mut match_len = (token & 0x0f) as usize + 4;
        if (token & 0x0f) == 15 {
            loop {
                if i >= src.len() {
                    return Err("LZ4 匹配长度越界".into());
                }
                let b = src[i];
                i += 1;
                match_len += b as usize;
                if b != 255 {
                    break;
                }
            }
        }
        if out.len() + match_len > 64 * 1024 * 1024 {
            return Err("LZ4 输出过大".into());
        }
        let start = out.len() - offset;
        for k in 0..match_len {
            let b = out[start + k];
            out.push(b);
        }
    }
    Ok(())
}

/// 115 响应解密后的数据由若干 [u16 LE 长度][LZ4 块] 拼接而成。
pub fn lz4_decompress_115(mut src: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while src.len() > 2 {
        let n = u16::from_le_bytes([src[0], src[1]]) as usize;
        if n == 0 {
            break;
        }
        if 2 + n > src.len() {
            return Err("LZ4 分帧长度越界".into());
        }
        lz4_block_decompress(&src[2..2 + n], &mut out)?;
        src = &src[2 + n..];
    }
    Ok(out)
}

/// 解密 115 上传接口的响应体（AES-CBC + LZ4）。
pub fn decrypt_upload_response(data: &[u8]) -> Result<Vec<u8>, String> {
    let plain = aes128_cbc_decrypt_115(&AES_KEY, &AES_IV, data);
    lz4_decompress_115(&plain)
}

// ------------------------------------------------------------------ upload init payload

/// 与 Python `urllib.parse.quote_plus` 对齐：保留 `A-Za-z0-9_.-~`，空格转 `+`，其余 %XX 大写。
pub fn quote_plus_py(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'~') {
            out.push(b as char);
        } else if b == b' ' {
            out.push('+');
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub struct UploadInitPayload {
    /// 查询参数 k_ec
    pub k_ec: String,
    /// 加密后的请求体
    pub body: Vec<u8>,
    /// 调试/测试用：加密前的 urlencoded 明文字符串
    pub plain: String,
    pub sig: String,
    pub token: String,
}

#[allow(clippy::too_many_arguments)]
pub fn build_upload_init(
    userid: &str,
    userkey: &str,
    fileid: &str,
    filename: &str,
    filesize: u64,
    target: &str,
    sign_key: &str,
    sign_val: &str,
    t: i64,
) -> UploadInitPayload {
    // sig = SHA1(userkey + hexlower(SHA1(userid+fileid+target+"0")) + "000000")
    let inner = sha1_digest(format!("{userid}{fileid}{target}0").as_bytes());
    let mut h = Sha1::new();
    h.update(userkey.as_bytes());
    h.update(hex_lower(&inner).as_bytes());
    h.update(b"000000");
    let sig = hex_upper(&h.finalize());

    // token = MD5(MD5_SALT + fileid + filesize + sign_key + sign_val + userid + t
    //            + hexlower(MD5(str(int(userid)))) + appversion)
    let uid_norm = userid
        .trim()
        .parse::<i64>()
        .map(|n| n.to_string())
        .unwrap_or_else(|_| userid.to_string());
    let mut tk = Vec::new();
    tk.extend_from_slice(MD5_SALT);
    tk.extend_from_slice(
        format!("{fileid}{filesize}{sign_key}{sign_val}{userid}{t}").as_bytes(),
    );
    tk.extend_from_slice(md5_hex(uid_norm.as_bytes()).as_bytes());
    tk.extend_from_slice(APP_VERSION.as_bytes());
    let token = md5_hex(&tk);

    // k_ec = base64(pubkey[0..15] + "\x00s\x00\x00\x00" + le32(t) + pubkey[15..] + "\x00\x01\x00\x00\x00" + le32(crc32))
    let mut tb = Vec::with_capacity(46);
    tb.extend_from_slice(&AES_PUBKEY[..15]);
    tb.extend_from_slice(&[0x00, b's', 0x00, 0x00, 0x00]);
    tb.extend_from_slice(&((t as u32) ^ 0).to_le_bytes());
    tb.extend_from_slice(&AES_PUBKEY[15..]);
    tb.extend_from_slice(&[0x00, 0x01, 0x00, 0x00, 0x00]);
    let mut crc_input = Vec::with_capacity(CRC_SALT.len() + tb.len());
    crc_input.extend_from_slice(CRC_SALT);
    crc_input.extend_from_slice(&tb);
    let crc = crc32(&crc_input);
    tb.extend_from_slice(&crc.to_le_bytes());
    let k_ec = base64::engine::general_purpose::STANDARD.encode(&tb);
    use base64::Engine as _;

    // urlencode(sorted(truthy payload items))
    let mut pairs: Vec<(String, String)> = vec![
        ("appversion".into(), APP_VERSION.to_string()),
        ("fileid".into(), fileid.to_string()),
        ("filename".into(), filename.to_string()),
        ("filesize".into(), filesize.to_string()),
        ("sig".into(), sig.clone()),
        ("t".into(), t.to_string()),
        ("target".into(), target.to_string()),
        ("token".into(), token.clone()),
        ("topupload".into(), "true".into()),
        ("userid".into(), userid.to_string()),
        ("userkey".into(), userkey.to_string()),
    ];
    if !sign_key.is_empty() {
        pairs.push(("sign_key".into(), sign_key.to_string()));
    }
    if !sign_val.is_empty() {
        pairs.push(("sign_val".into(), sign_val.to_string()));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    let plain = pairs
        .iter()
        .map(|(k, v)| format!("{}={}", quote_plus_py(k), quote_plus_py(v)))
        .collect::<Vec<_>>()
        .join("&");
    let body = aes128_cbc_encrypt_115(&AES_KEY, &AES_IV, plain.as_bytes());
    UploadInitPayload {
        k_ec,
        body,
        plain,
        sig,
        token,
    }
}

/// OSS（阿里云）PUT 请求签名（HMAC-SHA1 / base64），仅覆盖 callback、callback-var、security-token 三个 x-oss 头。
pub fn oss_put_authorization(
    access_key_id: &str,
    access_key_secret: &str,
    date: &str,
    callback_b64: &str,
    callback_var_b64: &str,
    security_token: &str,
    bucket: &str,
    object: &str,
) -> String {
    use base64::Engine as _;
    use hmac::{Hmac, Mac};
    type HmacSha1 = Hmac<Sha1>;
    let mut xoss: Vec<(&str, &str)> = vec![
        ("x-oss-callback", callback_b64),
        ("x-oss-callback-var", callback_var_b64),
        ("x-oss-security-token", security_token),
    ];
    xoss.sort_by(|a, b| a.0.cmp(b.0));
    let canonical: String = xoss.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let object = object.trim_start_matches('/');
    let string_to_sign = format!("PUT\n\n\n{date}\n{canonical}/{bucket}/{object}");
    let mut mac = HmacSha1::new_from_slice(access_key_secret.as_bytes()).expect("hmac key");
    mac.update(string_to_sign.as_bytes());
    let sig = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    format!("OSS {access_key_id}:{sig}")
}


pub fn b64_encode(data: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_vectors() {
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5_hex(b"abc"), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            md5_hex(b"message digest"),
            "f96b697d7cb7938d525a2f31aaf161d0"
        );
        assert_eq!(
            md5_hex(b"abcdefghijklmnopqrstuvwxyz"),
            "c3fcd3d76192e4007dfb496cca67e13b"
        );
    }

    #[test]
    fn crc32_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn aes_fips197_vector() {
        let key: [u8; 16] = [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
            0x0e, 0x0f,
        ];
        let rk = expand_key(&key);
        let mut block = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ];
        aes_encrypt_block(&mut block, &rk);
        assert_eq!(
            hex_lower(&block),
            "69c4e0d86a7b0430d8cdb78070b4c55a"
        );
        aes_decrypt_block(&mut block, &rk);
        assert_eq!(
            hex_lower(&block),
            "00112233445566778899aabbccddeeff"
        );
    }

    #[test]
    fn lz4_match_block() {
        // token 0x3B：字面量 3 字节 + match len 11+4=15，offset=3 → "abc" * 6
        let blk = [0x3b, 0x61, 0x62, 0x63, 0x03, 0x00];
        let mut out = Vec::new();
        lz4_block_decompress(&blk, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "abcabcabcabcabcabc");
    }

    include!("p115crypto_vectors.rs");
}
