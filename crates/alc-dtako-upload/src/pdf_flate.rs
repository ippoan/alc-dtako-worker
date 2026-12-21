//! 終端の欠けた FlateDecode stream を直す (Refs ippoan/alc-app#1191)。
//!
//! theearth (帳票エンジン) が作る日報・ETC の PDF は、FlateDecode stream のうちフォント等の一部で zlib データの
//! **終端ブロックと adler32 が無い** (中身は全部伸長でき、`/Length` は実バイト数と一致)。複合機によってはこれで刷れないので、
//! 取り込み口 ([`crate::print_docs`]) で R2 に置く前に、その stream だけを伸長して zlib で圧縮し直す。
//!
//! - 直す対象は、辞書に `/FlateDecode` と**直接の整数** `/Length` がある stream のうち、エラー無しで `/Length` バイトを
//!   食べ切ったのに終わり (`StreamEnd`) に届かないものだけ。正常な stream は触らない
//! - 直したら、本文 (ヘッダ〜最後の `endobj`) の直していない部分はバイト列のまま写し、xref 表・`startxref`・`%%EOF` を作り直す。
//!   trailer の辞書は元のまま写す
//! - 次のときは **PDF 全体を元のバイト列のまま返す** (悪化させない): 伸長がエラー・伸長後の大きさが上限超え・
//!   stream の `/Length` が間接参照か無い・`endstream` が見つからない・xref が古典的な表でない・trailer に `/Prev` がある・
//!   `obj` の前が `N G` の形でない。直す stream が 1 本も無いときも元のまま (正常な PDF は 1 バイトも変えない)
//!
//! 伸長後の大きさの上限は、wasm の線形メモリが 1 度伸びると縮まないため (`archive.rs` と同じ考え)。

use std::io::Write as _;
use std::str::FromStr;

use flate2::write::ZlibEncoder;
use flate2::{Compression, Decompress, FlushDecompress, Status};

/// 1 stream の伸長後の大きさの上限。
pub const MAX_STREAM_INFLATED_BYTES: usize = 16 * 1024 * 1024;

/// PDF 全体の FlateDecode stream の伸長後の大きさの合計の上限。
pub const MAX_TOTAL_INFLATED_BYTES: usize = 64 * 1024 * 1024;

/// 伸長の出力を一度に伸ばす幅。
const CHUNK: usize = 64 * 1024;

/// 終端の欠けた FlateDecode stream を直した PDF を返す (直すものが無い・直せないときは元のバイト列のまま)。
pub fn repair_truncated_flate(pdf: Vec<u8>) -> Vec<u8> {
    repair_with_limits(pdf, MAX_STREAM_INFLATED_BYTES, MAX_TOTAL_INFLATED_BYTES)
}

/// [`repair_truncated_flate`] の上限を引数で渡す形 (テストが小さい上限で呼ぶ)。
pub fn repair_with_limits(pdf: Vec<u8>, per_stream: usize, total: usize) -> Vec<u8> {
    repair(&pdf, per_stream, total).unwrap_or(pdf)
}

/// 直した PDF。`None` = 元のまま返す。
fn repair(pdf: &[u8], per_stream: usize, total: usize) -> Option<Vec<u8>> {
    let scan = scan(pdf, per_stream, total)?;
    (!scan.edits.is_empty()).then_some(())?;
    let (trailer, size) = classic_trailer(pdf)?;
    (!scan.objects.iter().any(|o| o.num >= size)).then_some(())?;
    Some(rebuild(pdf, &scan, trailer, size))
}

/// 間接 object の見出し (`N G obj`) の位置と番号。
struct Object {
    start: usize,
    num: usize,
    gen: u16,
}

/// 直す stream 1 本 (位置はどれも元の PDF の中)。
struct Edit {
    /// `/Length` の数字の始まりと終わり
    length_at: usize,
    length_end: usize,
    /// データの始まりと終わり
    data_at: usize,
    data_end: usize,
    /// 圧縮し直したデータ
    packed: Vec<u8>,
}

struct Scan {
    objects: Vec<Object>,
    edits: Vec<Edit>,
    /// 最後の `endobj` の直後
    body_end: usize,
}

/// 先頭から間接 object を順に読み、直す stream を集める。`None` = 元のまま返す。
fn scan(pdf: &[u8], per_stream: usize, total: usize) -> Option<Scan> {
    let mut objects = Vec::new();
    let mut edits = Vec::new();
    let mut used = 0;
    let mut pos = 0;
    while let Some(kw) = find(&pdf[pos..], b"obj").map(|i| pos + i) {
        let (start, num, gen) = header_before(pdf, kw)?;
        objects.push(Object { start, num, gen });
        let body = kw + 3;
        let end = body + find(&pdf[body..], b"endobj")?;
        let Some(s) = find(&pdf[body..end], b"stream") else {
            pos = end + 6;
            continue;
        };
        let dict = &pdf[body..body + s];
        let after_kw = body + s + 6;
        let eol = [&b"\r\n"[..], b"\n"]
            .into_iter()
            .find(|e| pdf[after_kw..].starts_with(e))?;
        let (length_at, length_end, n) = direct_length(dict)?;
        let data_at = after_kw + eol.len();
        let data = pdf.get(data_at..data_at.checked_add(n)?)?;
        let data_end = data_at + n;
        let es = data_end + ws_len(&pdf[data_end..]);
        pdf[es..].starts_with(b"endstream").then_some(())?;
        pos = es + find(&pdf[es..], b"endobj")? + 6;
        if find(dict, b"/FlateDecode").is_none() {
            continue;
        }
        let (ended, raw) = inflate(data, per_stream.min(total - used))?;
        used += raw.len();
        if !ended {
            let edit = Edit {
                length_at: body + length_at,
                length_end: body + length_end,
                data_at,
                data_end,
                packed: deflate(&raw)?,
            };
            edits.push(edit);
        }
    }
    let body_end = pos;
    Some(Scan {
        objects,
        edits,
        body_end,
    })
}

/// `obj` の前の `N G ` を読む (見出しの始まり・番号・世代)。形が違えば `None`。
fn header_before(pdf: &[u8], kw: usize) -> Option<(usize, usize, u16)> {
    let s = strip_ws_back(&pdf[..kw])?;
    let (s, gen) = digits_back(s)?;
    let s = strip_ws_back(s)?;
    let (s, num) = digits_back(s)?;
    s.last().is_none_or(|b| is_ws(*b)).then_some(())?;
    Some((s.len(), parse(num)?, parse(gen)?))
}

/// stream の辞書の直接の整数 `/Length` (数字の始まり・終わり・値)。間接参照・無いときは `None`。
fn direct_length(dict: &[u8]) -> Option<(usize, usize, usize)> {
    let (at, end, n, indirect) = key_number(dict, b"/Length")?;
    (!indirect).then_some((at, end, n))
}

/// 辞書の `key` の値の整数 (数字の始まり・終わり・値・間接参照か)。`/Length1` のような長い名前は飛ばす。
fn key_number(dict: &[u8], key: &[u8]) -> Option<(usize, usize, usize, bool)> {
    let mut from = 0;
    let after = loop {
        let k = from + find(&dict[from..], key)? + key.len();
        if dict.get(k).is_some_and(|b| is_ws(*b)) {
            break k;
        }
        from = k;
    };
    let at = after + ws_len(&dict[after..]);
    let end = at + digit_len(&dict[at..]);
    let value = parse(&dict[at..end])?;
    let rest = &dict[end..];
    let rest = &rest[ws_len(rest)..];
    let gen = digit_len(rest);
    let indirect = gen > 0 && rest[gen..][ws_len(&rest[gen..])..].starts_with(b"R");
    Some((at, end, value, indirect))
}

/// zlib データを伸長する (終わりに届いたか・中身)。エラー・`limit` 超え・入力を残して進まないときは `None`。
fn inflate(data: &[u8], limit: usize) -> Option<(bool, Vec<u8>)> {
    let mut z = Decompress::new(true);
    let mut out = Vec::new();
    loop {
        out.reserve(CHUNK.min(limit + 1 - out.len()));
        let consumed = usize::try_from(z.total_in()).ok()?;
        let produced = out.len();
        let status = z.decompress_vec(&data[consumed..], &mut out, FlushDecompress::None);
        let status = status.ok()?;
        if out.len() > limit {
            return None;
        }
        if status == Status::StreamEnd {
            return Some((true, out));
        }
        let now_in = usize::try_from(z.total_in()).ok()?;
        if out.len() == produced && now_in == consumed {
            // 進まない = 入力を食べ切った (終端ブロック・adler32 の欠け)
            return (consumed == data.len()).then_some((false, out));
        }
    }
}

/// zlib で終わりまで圧縮する。
fn deflate(raw: &[u8]) -> Option<Vec<u8>> {
    let mut e = ZlibEncoder::new(Vec::new(), Compression::default());
    e.write_all(raw).ok()?;
    e.finish().ok()
}

/// 古典的な xref 表の trailer (`trailer` から `startxref` の前まで) と `/Size`。
/// xref stream・増分更新 (`/Prev`)・`/Size` が無いときは `None`。
fn classic_trailer(pdf: &[u8]) -> Option<(&[u8], usize)> {
    let sx = rfind(pdf, b"startxref")?;
    let rest = &pdf[sx + 9..];
    let rest = &rest[ws_len(rest)..];
    let off: usize = parse(&rest[..digit_len(rest)])?;
    let xref = pdf.get(off..sx)?;
    xref.starts_with(b"xref").then_some(())?;
    let trailer = &xref[find(xref, b"trailer")?..];
    find(trailer, b"/Prev").is_none().then_some(())?;
    let (_, _, size, _) = key_number(trailer, b"/Size")?;
    Some((trailer, size))
}

/// 本文を直した stream で組み直し、xref 表・trailer・`startxref`・`%%EOF` を付ける。
fn rebuild(pdf: &[u8], scan: &Scan, trailer: &[u8], size: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(pdf.len());
    let mut from = 0;
    // (元の位置, 新しい位置): 直した stream の直後
    let mut marks: Vec<(usize, usize)> = Vec::new();
    for e in &scan.edits {
        out.extend_from_slice(&pdf[from..e.length_at]);
        out.extend_from_slice(e.packed.len().to_string().as_bytes());
        out.extend_from_slice(&pdf[e.length_end..e.data_at]);
        out.extend_from_slice(&e.packed);
        from = e.data_end;
        marks.push((from, out.len()));
    }
    out.extend_from_slice(&pdf[from..scan.body_end]);
    out.push(b'\n');
    let moved = |old: usize| {
        let mark = marks.iter().rev().find(|(o, _)| *o <= old);
        mark.map_or(old, |(o, n)| n + (old - o))
    };
    let mut entries = vec![None; size];
    for o in &scan.objects {
        entries[o.num] = Some((moved(o.start), o.gen));
    }
    let xref_at = out.len();
    out.extend_from_slice(format!("xref\n0 {size}\n").as_bytes());
    for entry in entries {
        let line = match entry {
            Some((at, gen)) => format!("{at:010} {gen:05} n \n"),
            None => "0000000000 65535 f \n".to_owned(),
        };
        out.extend_from_slice(line.as_bytes());
    }
    out.extend_from_slice(trailer);
    out.extend_from_slice(format!("startxref\n{xref_at}\n%%EOF\n").as_bytes());
    out
}

fn is_ws(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b'\x0c' | b'\0')
}

fn ws_len(s: &[u8]) -> usize {
    s.iter().take_while(|b| is_ws(**b)).count()
}

fn digit_len(s: &[u8]) -> usize {
    s.iter().take_while(|b| b.is_ascii_digit()).count()
}

/// 末尾の空白を 1 つ以上剥がす (無ければ `None`)。
fn strip_ws_back(s: &[u8]) -> Option<&[u8]> {
    let n = s.iter().rev().take_while(|b| is_ws(**b)).count();
    (n > 0).then(|| &s[..s.len() - n])
}

/// 末尾の数字を 1 桁以上切り出す (残り・数字。無ければ `None`)。
fn digits_back(s: &[u8]) -> Option<(&[u8], &[u8])> {
    let n = s.iter().rev().take_while(|b| b.is_ascii_digit()).count();
    (n > 0).then(|| s.split_at(s.len() - n))
}

fn parse<T: FromStr>(digits: &[u8]) -> Option<T> {
    std::str::from_utf8(digits).ok()?.parse().ok()
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn rfind(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).rposition(|w| w == needle)
}
