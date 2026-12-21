//! `Accept` header parsing and content negotiation for QIDO-RS and WADO-RS.

use std::fmt;

const OCTET: &str = "application/octet-stream";
const DICOM: &str = "application/dicom";
const DICOM_JSON: &str = "application/dicom+json";
const BE_EXPLICIT: &str = "1.2.840.10008.1.2.2";
const LE_EXPLICIT: &str = "1.2.840.10008.1.2.1";
const JPHC: &str = "image/jphc";
/// HTJ2K Lossless RPCL: the transfer syntax of HTJ2K copies.
const HTJ2K_RPCL: &str = "1.2.840.10008.1.2.4.202";
/// HTJ2K Lossless Only, which an RPCL codestream also satisfies.
const HTJ2K_LOSSLESS: &str = "1.2.840.10008.1.2.4.201";
const RLE: &str = "1.2.840.10008.1.2.5";
const JPEG_BASELINE: &str = "1.2.840.10008.1.2.4.50";
const JPEG_LOSSLESS_P14: &str = "1.2.840.10008.1.2.4.57";
const JPEG_LOSSLESS_SV1: &str = "1.2.840.10008.1.2.4.70";
const HTJ2K_LOSSY: &str = "1.2.840.10008.1.2.4.203";
const JLS: &str = "image/jls";
const JPEGLS_LOSSLESS: &str = "1.2.840.10008.1.2.4.80";
const JPEGLS_NEAR_LOSSLESS: &str = "1.2.840.10008.1.2.4.81";
const JP2: &str = "image/jp2";
const J2K_LOSSLESS: &str = "1.2.840.10008.1.2.4.90";
const J2K_LOSSY: &str = "1.2.840.10008.1.2.4.91";

/// One entry of an `Accept` header.
#[derive(Debug, Clone, PartialEq)]
pub struct MediaRange {
    /// Lower-case `type/subtype`.
    pub essence: String,
    /// The `type=` parameter (multipart/related), quotes removed.
    pub multipart_type: Option<String>,
    pub transfer_syntax: Option<String>,
    pub q: f32,
}

/// The request cannot be served in any accepted form (HTTP 406).
#[derive(Debug, Clone, PartialEq)]
pub struct NotAcceptable(pub String);

impl fmt::Display for NotAcceptable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "not acceptable: {}", self.0)
    }
}

impl std::error::Error for NotAcceptable {}

/// Splits on `sep` outside double quotes. An unbalanced quote runs to the end.
fn split_unquoted(s: &str, sep: char) -> Vec<&str> {
    let mut out = Vec::new();
    let mut in_quotes = false;
    let mut start = 0;
    for (i, c) in s.char_indices() {
        if c == '"' {
            in_quotes = !in_quotes;
        } else if c == sep && !in_quotes {
            out.push(&s[start..i]);
            start = i + c.len_utf8();
        }
    }
    out.push(&s[start..]);
    out
}

fn unquote(v: &str) -> String {
    v.trim().trim_matches('"').trim().to_owned()
}

/// Parses an `Accept` header. A missing or empty header gives one `*/*`.
/// Malformed entries are skipped; a bad q-value counts as 1.
pub fn parse_accept(header: Option<&str>) -> Vec<MediaRange> {
    let mut ranges = Vec::new();
    for item in split_unquoted(header.unwrap_or(""), ',') {
        let mut parts = split_unquoted(item, ';').into_iter();
        let essence = parts.next().unwrap_or("").trim().to_ascii_lowercase();
        if essence.is_empty() || essence.matches('/').count() != 1 {
            continue;
        }
        let mut range = MediaRange {
            essence,
            multipart_type: None,
            transfer_syntax: None,
            q: 1.0,
        };
        for param in parts {
            let Some((name, value)) = param.split_once('=') else {
                continue;
            };
            let value = unquote(value);
            match name.trim().to_ascii_lowercase().as_str() {
                "type" if !value.is_empty() => {
                    range.multipart_type = Some(value.to_ascii_lowercase())
                }
                "transfer-syntax" if !value.is_empty() => range.transfer_syntax = Some(value),
                "q" => {
                    if let Ok(q) = value.parse::<f32>()
                        && (0.0..=1.0).contains(&q)
                    {
                        range.q = q;
                    }
                }
                _ => {}
            }
        }
        ranges.push(range);
    }
    if ranges.is_empty() {
        ranges.push(MediaRange {
            essence: "*/*".into(),
            multipart_type: None,
            transfer_syntax: None,
            q: 1.0,
        });
    }
    ranges
}

/// Ranges with q > 0, highest q first, ties in header order.
fn by_preference(accept: &[MediaRange]) -> Vec<&MediaRange> {
    let mut v: Vec<&MediaRange> = accept.iter().filter(|r| r.q > 0.0).collect();
    v.sort_by(|a, b| b.q.total_cmp(&a.q));
    v
}

/// Whether the response is one bare part (`true`) or multipart/related
/// (`false`), and the media type asked for. `None` if the range cannot
/// describe a part (for example `multipart/related` with no `type`).
fn requested_kind(r: &MediaRange) -> Option<(bool, &str)> {
    match r.essence.as_str() {
        "*/*" | "application/*" | "multipart/*" | "image/*" => Some((false, "*/*")),
        "multipart/related" => r.multipart_type.as_deref().map(|t| (false, t)),
        other => Some((true, other)),
    }
}

/// Accepts JSON for QIDO-RS and metadata.
pub fn negotiate_json(accept: &[MediaRange]) -> Result<(), NotAcceptable> {
    for r in by_preference(accept) {
        let ok = match r.essence.as_str() {
            "*/*" | "application/*" | DICOM_JSON | "application/json" => true,
            "multipart/related" => r.multipart_type.as_deref() == Some(DICOM_JSON),
            _ => false,
        };
        if ok {
            return Ok(());
        }
    }
    Err(NotAcceptable(
        "only application/dicom+json is available here".into(),
    ))
}

#[derive(Debug, Clone, PartialEq)]
pub struct InstancePlan {
    /// A bare `application/dicom` response (no multipart wrapper).
    pub single_part: bool,
}

/// `Content-Type` of an instance part.
pub fn instance_part_type(ts: &str) -> String {
    format!("{DICOM}; transfer-syntax={ts}")
}

/// Negotiates a whole-instance retrieve. Instances are sent as stored, so a
/// specific transfer syntax must equal every stored one.
pub fn negotiate_instances(
    accept: &[MediaRange],
    stored_ts: &[&str],
    count: usize,
) -> Result<InstancePlan, NotAcceptable> {
    for r in by_preference(accept) {
        let Some((single, media)) = requested_kind(r) else {
            continue;
        };
        if media != DICOM && media != "*/*" {
            continue;
        }
        if let Some(ts) = r.transfer_syntax.as_deref()
            && ts != "*"
            && stored_ts.iter().any(|s| *s != ts)
        {
            continue;
        }
        if single && count != 1 {
            continue;
        }
        return Ok(InstancePlan {
            single_part: single,
        });
    }
    Err(NotAcceptable(
        "no acceptable media type or transfer syntax for application/dicom".into(),
    ))
}

/// The image media type for an encapsulated transfer syntax. Native: `None`.
pub fn media_type_for_ts(ts: &str) -> Option<&'static str> {
    Some(match ts {
        "1.2.840.10008.1.2.4.50"
        | "1.2.840.10008.1.2.4.51"
        | "1.2.840.10008.1.2.4.57"
        | "1.2.840.10008.1.2.4.70" => "image/jpeg",
        "1.2.840.10008.1.2.4.80" | "1.2.840.10008.1.2.4.81" => "image/jls",
        "1.2.840.10008.1.2.4.90" | "1.2.840.10008.1.2.4.91" => "image/jp2",
        "1.2.840.10008.1.2.4.201" | "1.2.840.10008.1.2.4.202" | "1.2.840.10008.1.2.4.203" => {
            "image/jphc"
        }
        "1.2.840.10008.1.2.5" => "image/dicom-rle",
        "1.2.840.10008.1.2.4.110" | "1.2.840.10008.1.2.4.111" | "1.2.840.10008.1.2.4.112" => {
            "image/jxl"
        }
        _ => return None,
    })
}

/// Output image format for PS3.18 `/rendered` and `/thumbnail` responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderedFormat {
    Jpeg,
    Png,
}

impl RenderedFormat {
    /// MIME media type for this rendered format.
    pub fn mime_type(self) -> &'static str {
        match self {
            Self::Jpeg => "image/jpeg",
            Self::Png => "image/png",
        }
    }
}

/// Content negotiation outcome for PS3.18 `/rendered` and `/thumbnail` responses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedPlan {
    /// Whether the response is a single image body (otherwise `multipart/related`).
    pub single_part: bool,
    pub format: RenderedFormat,
}

/// Negotiates rendered image output (`image/jpeg` or `image/png`) for `count` parts.
pub fn negotiate_rendered(
    accept: &[MediaRange],
    count: usize,
) -> Result<RenderedPlan, NotAcceptable> {
    if count == 0 {
        return Err(NotAcceptable("no frames available to render".into()));
    }
    for r in by_preference(accept) {
        let plan = match r.essence.as_str() {
            "*/*" | "image/*" => Some(RenderedPlan {
                single_part: count == 1,
                format: RenderedFormat::Jpeg,
            }),
            "image/jpeg" if count == 1 => Some(RenderedPlan {
                single_part: true,
                format: RenderedFormat::Jpeg,
            }),
            "image/png" if count == 1 => Some(RenderedPlan {
                single_part: true,
                format: RenderedFormat::Png,
            }),
            "multipart/related" => match r.multipart_type.as_deref() {
                Some("image/jpeg") => Some(RenderedPlan {
                    single_part: false,
                    format: RenderedFormat::Jpeg,
                }),
                Some("image/png") => Some(RenderedPlan {
                    single_part: false,
                    format: RenderedFormat::Png,
                }),
                _ => None,
            },
            _ => None,
        };
        if let Some(p) = plan {
            return Ok(p);
        }
    }
    Err(NotAcceptable(
        "only image/jpeg and image/png are available here".into(),
    ))
}

/// What is stored for the frames being served.
#[derive(Debug, Clone)]
pub struct FrameSource<'a> {
    pub transfer_syntax: &'a str,
    pub encapsulated: bool,
    pub bits_allocated: u16,
    /// An HTJ2K copy (`1.2.840.10008.1.2.4.202`) can be served: the frames
    /// are eligible and copies are not turned off.
    pub copy_possible: bool,
    /// `transfer-syntax=*`, `*/*` and no `Accept` select the copy
    /// (`[htj2k] prefer_for_wildcard`).
    pub prefer_copy_for_wildcard: bool,
    /// Can transcode frames on-demand to RLE Lossless (`1.2.840.10008.1.2.5`).
    pub can_transcode_rle: bool,
    /// Can transcode frames on-demand to JPEG Baseline (`1.2.840.10008.1.2.4.50`).
    pub can_transcode_jpeg: bool,
    /// Can transcode frames on-demand to HTJ2K Lossy (`1.2.840.10008.1.2.4.203`).
    pub can_transcode_htj2k_lossy: bool,
    /// Can transcode frames on-demand to JPEG-LS Lossless (`1.2.840.10008.1.2.4.80`).
    pub can_transcode_jpegls_lossless: bool,
    /// Can transcode frames on-demand to JPEG-LS Near-Lossless (`1.2.840.10008.1.2.4.81`).
    pub can_transcode_jpegls_near_lossless: bool,
    /// Can transcode frames on-demand to JPEG 2000 Part 1 Lossless (`1.2.840.10008.1.2.4.90`).
    pub can_transcode_j2k_lossless: bool,
    /// Can transcode frames on-demand to JPEG 2000 Part 1 Irreversible (`1.2.840.10008.1.2.4.91`).
    pub can_transcode_j2k_lossy: bool,
    /// Can transcode frames on-demand to JPEG Lossless Process 14 (`1.2.840.10008.1.2.4.57`).
    pub can_transcode_jpeg_lossless_p14: bool,
    /// Can transcode frames on-demand to JPEG Lossless SV1 (`1.2.840.10008.1.2.4.70`).
    pub can_transcode_jpeg_lossless_sv1: bool,
    /// Can decode encapsulated frames on-demand to native little-endian (`1.2.840.10008.1.2.1`).
    pub can_decode_to_native: bool,
}

impl<'a> FrameSource<'a> {
    /// Creates a `FrameSource` with copy and transcode capabilities disabled.
    pub fn new(transfer_syntax: &'a str, encapsulated: bool, bits_allocated: u16) -> Self {
        Self {
            transfer_syntax,
            encapsulated,
            bits_allocated,
            copy_possible: false,
            prefer_copy_for_wildcard: false,
            can_transcode_rle: false,
            can_transcode_jpeg: false,
            can_transcode_htj2k_lossy: false,
            can_transcode_jpegls_lossless: false,
            can_transcode_jpegls_near_lossless: false,
            can_transcode_j2k_lossless: false,
            can_transcode_j2k_lossy: false,
            can_transcode_jpeg_lossless_p14: false,
            can_transcode_jpeg_lossless_sv1: false,
            can_decode_to_native: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartPlan {
    pub single_part: bool,
    /// `Content-Type` of each part.
    pub part_content_type: String,
    /// Swap each 16- or 32-bit word (big-endian source, little-endian wanted).
    pub byte_swap: bool,
    /// Serve the HTJ2K copy instead of the stored frames.
    pub use_copy: bool,
    /// Target transfer syntax UID if on-demand transcoding is required.
    pub transcode_to: Option<&'static str>,
}

/// Negotiates frames and Pixel Data bulk. `part_count` is the number of parts
/// the response will hold.
pub fn negotiate_frames(
    accept: &[MediaRange],
    src: &FrameSource,
    part_count: usize,
) -> Result<PartPlan, NotAcceptable> {
    let stored = src.transfer_syntax;
    let stored_media = if src.encapsulated {
        media_type_for_ts(stored)
    } else {
        None
    };
    for r in by_preference(accept) {
        let Some((single, media)) = requested_kind(r) else {
            continue;
        };
        if single && part_count != 1 {
            continue;
        }
        let ts = r.transfer_syntax.as_deref();
        if src.copy_possible
            && let Some(copy_media) = copy_media(r, media, ts, src.prefer_copy_for_wildcard)
        {
            return Ok(PartPlan {
                single_part: single,
                part_content_type: format!("{copy_media}; transfer-syntax={HTJ2K_RPCL}"),
                byte_swap: false,
                use_copy: true,
                transcode_to: None,
            });
        }
        let ts_ok = ts.is_none_or(|t| t == "*" || t == stored);
        let plan = |content_type: String, byte_swap: bool| PartPlan {
            single_part: single,
            part_content_type: content_type,
            byte_swap,
            use_copy: false,
            transcode_to: None,
        };
        let as_stored = |media: &str| plan(format!("{media}; transfer-syntax={stored}"), false);
        let found = match media {
            // A wildcard range that names an explicit transfer syntax only matches
            // as-stored if the stored transfer syntax matches it.
            "*/*" if !ts_ok => None,
            "*/*" => Some(as_stored(stored_media.unwrap_or(OCTET))),
            OCTET => match ts {
                // Native pixels as little-endian; nothing else qualifies.
                None if !src.encapsulated => {
                    let swap = stored == BE_EXPLICIT && matches!(src.bits_allocated, 16 | 32);
                    Some(plan(
                        format!("{OCTET}; transfer-syntax={LE_EXPLICIT}"),
                        swap,
                    ))
                }
                None => None,
                Some(_) if ts_ok => Some(as_stored(OCTET)),
                Some(_) => None,
            },
            m if stored_media == Some(m) && ts_ok => Some(as_stored(m)),
            _ => None,
        };
        if let Some(p) = found {
            return Ok(p);
        }
        if let Some((target_ts, content_type)) = transcode_plan(r, media, ts, src) {
            return Ok(PartPlan {
                single_part: single,
                part_content_type: content_type,
                byte_swap: false,
                use_copy: false,
                transcode_to: Some(target_ts),
            });
        }
    }
    Err(NotAcceptable(format!(
        "frames are stored as {stored} and cannot be served in an accepted form"
    )))
}

fn transcode_plan(
    r: &MediaRange,
    media: &str,
    ts: Option<&str>,
    src: &FrameSource,
) -> Option<(&'static str, String)> {
    let wildcard_ts = ts.is_none_or(|t| t == "*");
    let wildcard_media = |default_img: &'static str| {
        if r.essence == "application/*" {
            OCTET
        } else {
            default_img
        }
    };
    match media {
        "image/dicom-rle" if (wildcard_ts || ts == Some(RLE)) && src.can_transcode_rle => {
            Some((RLE, format!("image/dicom-rle; transfer-syntax={RLE}")))
        }
        "image/jpeg" if (wildcard_ts || ts == Some(JPEG_BASELINE)) && src.can_transcode_jpeg => {
            Some((
                JPEG_BASELINE,
                format!("image/jpeg; transfer-syntax={JPEG_BASELINE}"),
            ))
        }
        "image/jpeg" if ts == Some(JPEG_LOSSLESS_P14) && src.can_transcode_jpeg_lossless_p14 => {
            Some((
                JPEG_LOSSLESS_P14,
                format!("image/jpeg; transfer-syntax={JPEG_LOSSLESS_P14}"),
            ))
        }
        "image/jpeg" if ts == Some(JPEG_LOSSLESS_SV1) && src.can_transcode_jpeg_lossless_sv1 => {
            Some((
                JPEG_LOSSLESS_SV1,
                format!("image/jpeg; transfer-syntax={JPEG_LOSSLESS_SV1}"),
            ))
        }
        JP2 if (wildcard_ts || ts == Some(J2K_LOSSLESS)) && src.can_transcode_j2k_lossless => {
            Some((
                J2K_LOSSLESS,
                format!("{JP2}; transfer-syntax={J2K_LOSSLESS}"),
            ))
        }
        JP2 if ts == Some(J2K_LOSSY) && src.can_transcode_j2k_lossy => {
            Some((J2K_LOSSY, format!("{JP2}; transfer-syntax={J2K_LOSSY}")))
        }
        JPHC if ts == Some(HTJ2K_LOSSY) && src.can_transcode_htj2k_lossy => Some((
            HTJ2K_LOSSY,
            format!("{JPHC}; transfer-syntax={HTJ2K_LOSSY}"),
        )),
        JLS if (wildcard_ts || ts == Some(JPEGLS_LOSSLESS))
            && src.can_transcode_jpegls_lossless =>
        {
            Some((
                JPEGLS_LOSSLESS,
                format!("{JLS}; transfer-syntax={JPEGLS_LOSSLESS}"),
            ))
        }
        JLS if ts == Some(JPEGLS_NEAR_LOSSLESS) && src.can_transcode_jpegls_near_lossless => {
            Some((
                JPEGLS_NEAR_LOSSLESS,
                format!("{JLS}; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            ))
        }
        OCTET if ts == Some(RLE) && src.can_transcode_rle => {
            Some((RLE, format!("{OCTET}; transfer-syntax={RLE}")))
        }
        OCTET if ts == Some(JPEG_BASELINE) && src.can_transcode_jpeg => Some((
            JPEG_BASELINE,
            format!("{OCTET}; transfer-syntax={JPEG_BASELINE}"),
        )),
        OCTET if ts == Some(JPEG_LOSSLESS_P14) && src.can_transcode_jpeg_lossless_p14 => Some((
            JPEG_LOSSLESS_P14,
            format!("{OCTET}; transfer-syntax={JPEG_LOSSLESS_P14}"),
        )),
        OCTET if ts == Some(JPEG_LOSSLESS_SV1) && src.can_transcode_jpeg_lossless_sv1 => Some((
            JPEG_LOSSLESS_SV1,
            format!("{OCTET}; transfer-syntax={JPEG_LOSSLESS_SV1}"),
        )),
        OCTET if ts == Some(J2K_LOSSLESS) && src.can_transcode_j2k_lossless => Some((
            J2K_LOSSLESS,
            format!("{OCTET}; transfer-syntax={J2K_LOSSLESS}"),
        )),
        OCTET if ts == Some(J2K_LOSSY) && src.can_transcode_j2k_lossy => {
            Some((J2K_LOSSY, format!("{OCTET}; transfer-syntax={J2K_LOSSY}")))
        }
        OCTET if ts == Some(HTJ2K_LOSSY) && src.can_transcode_htj2k_lossy => Some((
            HTJ2K_LOSSY,
            format!("{OCTET}; transfer-syntax={HTJ2K_LOSSY}"),
        )),
        OCTET if ts == Some(JPEGLS_LOSSLESS) && src.can_transcode_jpegls_lossless => Some((
            JPEGLS_LOSSLESS,
            format!("{OCTET}; transfer-syntax={JPEGLS_LOSSLESS}"),
        )),
        OCTET if ts == Some(JPEGLS_NEAR_LOSSLESS) && src.can_transcode_jpegls_near_lossless => {
            Some((
                JPEGLS_NEAR_LOSSLESS,
                format!("{OCTET}; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            ))
        }
        OCTET
            if (wildcard_ts || ts == Some(LE_EXPLICIT))
                && src.encapsulated
                && src.can_decode_to_native =>
        {
            Some((
                LE_EXPLICIT,
                format!("{OCTET}; transfer-syntax={LE_EXPLICIT}"),
            ))
        }
        "*/*" => match ts {
            Some(HTJ2K_LOSSY) if src.can_transcode_htj2k_lossy => {
                let mt = wildcard_media(JPHC);
                Some((HTJ2K_LOSSY, format!("{mt}; transfer-syntax={HTJ2K_LOSSY}")))
            }
            Some(J2K_LOSSLESS) if src.can_transcode_j2k_lossless => {
                let mt = wildcard_media(JP2);
                Some((
                    J2K_LOSSLESS,
                    format!("{mt}; transfer-syntax={J2K_LOSSLESS}"),
                ))
            }
            Some(J2K_LOSSY) if src.can_transcode_j2k_lossy => {
                let mt = wildcard_media(JP2);
                Some((J2K_LOSSY, format!("{mt}; transfer-syntax={J2K_LOSSY}")))
            }
            Some(RLE) if src.can_transcode_rle => {
                let mt = wildcard_media("image/dicom-rle");
                Some((RLE, format!("{mt}; transfer-syntax={RLE}")))
            }
            Some(JPEG_BASELINE) if src.can_transcode_jpeg => {
                let mt = wildcard_media("image/jpeg");
                Some((
                    JPEG_BASELINE,
                    format!("{mt}; transfer-syntax={JPEG_BASELINE}"),
                ))
            }
            Some(JPEG_LOSSLESS_P14) if src.can_transcode_jpeg_lossless_p14 => {
                let mt = wildcard_media("image/jpeg");
                Some((
                    JPEG_LOSSLESS_P14,
                    format!("{mt}; transfer-syntax={JPEG_LOSSLESS_P14}"),
                ))
            }
            Some(JPEG_LOSSLESS_SV1) if src.can_transcode_jpeg_lossless_sv1 => {
                let mt = wildcard_media("image/jpeg");
                Some((
                    JPEG_LOSSLESS_SV1,
                    format!("{mt}; transfer-syntax={JPEG_LOSSLESS_SV1}"),
                ))
            }
            Some(JPEGLS_LOSSLESS) if src.can_transcode_jpegls_lossless => {
                let mt = wildcard_media(JLS);
                Some((
                    JPEGLS_LOSSLESS,
                    format!("{mt}; transfer-syntax={JPEGLS_LOSSLESS}"),
                ))
            }
            Some(JPEGLS_NEAR_LOSSLESS) if src.can_transcode_jpegls_near_lossless => {
                let mt = wildcard_media(JLS);
                Some((
                    JPEGLS_NEAR_LOSSLESS,
                    format!("{mt}; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
                ))
            }
            Some(LE_EXPLICIT)
                if r.essence != "image/*" && src.encapsulated && src.can_decode_to_native =>
            {
                Some((
                    LE_EXPLICIT,
                    format!("{OCTET}; transfer-syntax={LE_EXPLICIT}"),
                ))
            }
            _ => None,
        },
        _ => None,
    }
}

/// The part media type when range `r` (requesting `media` in transfer
/// syntax `ts`) selects the HTJ2K copy; `None` when it does not.
/// `image/jphc` with no syntax, `*`, `.201` or `.202`, and
/// `application/octet-stream` with `.202`, always select it; wildcards
/// only when `prefer_wildcard`.
fn copy_media(
    r: &MediaRange,
    media: &str,
    ts: Option<&str>,
    prefer_wildcard: bool,
) -> Option<&'static str> {
    let wildcard_ts = ts.is_none_or(|t| t == "*");
    match media {
        JPHC if matches!(ts, None | Some("*" | HTJ2K_RPCL | HTJ2K_LOSSLESS)) => Some(JPHC),
        OCTET if ts == Some(HTJ2K_RPCL) => Some(OCTET),
        OCTET if ts == Some("*") && prefer_wildcard => Some(OCTET),
        "*/*"
            if matches!(ts, Some(HTJ2K_RPCL | HTJ2K_LOSSLESS))
                || (wildcard_ts && prefer_wildcard) =>
        {
            Some(if r.essence == "application/*" {
                OCTET
            } else {
                JPHC
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LE: &str = "1.2.840.10008.1.2.1";
    const IMPLICIT: &str = "1.2.840.10008.1.2";
    const JPEG: &str = "1.2.840.10008.1.2.4.50";
    const HTJ2K: &str = "1.2.840.10008.1.2.4.201";

    fn src(ts: &str, enc: bool, bits: u16) -> FrameSource<'_> {
        FrameSource::new(ts, enc, bits)
    }

    /// Native little-endian 16-bit frames with a copy available.
    fn copyable(prefer: bool) -> FrameSource<'static> {
        FrameSource {
            copy_possible: true,
            prefer_copy_for_wildcard: prefer,
            ..src(LE, false, 16)
        }
    }

    const RPCL: &str = "1.2.840.10008.1.2.4.202";

    fn frames(h: &str, s: &FrameSource, n: usize) -> Result<PartPlan, NotAcceptable> {
        negotiate_frames(&parse_accept(Some(h)), s, n)
    }

    const OHIF: &str = "multipart/related; type=application/octet-stream; transfer-syntax=*";
    const OHIF_Q: &str = "multipart/related; type=\"application/octet-stream\"; transfer-syntax=*";
    const DWC: &str = "multipart/related; type=\"application/octet-stream\"";
    const BROWSER: &str = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8";

    #[test]
    fn accept_missing_is_any() {
        let r = parse_accept(None);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].essence, "*/*");
        assert_eq!(r[0].q, 1.0);
        assert_eq!(parse_accept(Some("  ")).len(), 1);
    }

    #[test]
    fn accept_quoted_and_unquoted_type() {
        for h in [OHIF, OHIF_Q] {
            let r = parse_accept(Some(h));
            assert_eq!(r.len(), 1);
            assert_eq!(r[0].essence, "multipart/related");
            assert_eq!(r[0].multipart_type.as_deref(), Some(OCTET));
            assert_eq!(r[0].transfer_syntax.as_deref(), Some("*"));
        }
        let r = parse_accept(Some(DWC));
        assert_eq!(r[0].multipart_type.as_deref(), Some(OCTET));
        assert_eq!(r[0].transfer_syntax, None);
    }

    #[test]
    fn accept_q_values_order() {
        let r = parse_accept(Some("a/b;q=0.5, c/d, e/f;q=bogus, g/h;q=7"));
        let q: Vec<f32> = r.iter().map(|m| m.q).collect();
        assert_eq!(q, [0.5, 1.0, 1.0, 1.0]);
        let order: Vec<&str> = by_preference(&r)
            .iter()
            .map(|m| m.essence.as_str())
            .collect();
        assert_eq!(order, ["c/d", "e/f", "g/h", "a/b"]);
    }

    #[test]
    fn accept_multiple_ranges() {
        let r = parse_accept(Some(BROWSER));
        let e: Vec<&str> = r.iter().map(|m| m.essence.as_str()).collect();
        assert_eq!(
            e,
            [
                "text/html",
                "application/xhtml+xml",
                "application/xml",
                "*/*"
            ]
        );
        assert_eq!(r[3].q, 0.8);
        // A comma or semicolon inside quotes does not split.
        let r = parse_accept(Some(
            "multipart/related; type=\"a/b,c\"; transfer-syntax=1.2",
        ));
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].multipart_type.as_deref(), Some("a/b,c"));
    }

    #[test]
    fn accept_malformed_never_panics() {
        for h in [
            "\"",
            "a/b; type=\"",
            ";;;",
            ",,,",
            "a/b;=",
            "a/b; q=",
            "noslash",
            "a/b/c",
            "\u{1F600}/x;q=\u{1F600}",
            "multipart/related; type=",
        ] {
            let _ = parse_accept(Some(h));
        }
        assert_eq!(parse_accept(Some("a/b; q=")).len(), 1);
    }

    #[test]
    fn json_xml_only_406() {
        let r = parse_accept(Some("application/dicom+xml"));
        assert!(negotiate_json(&r).is_err());
        let r = parse_accept(Some("text/xml, application/xml;q=0.9"));
        assert!(negotiate_json(&r).is_err());
        let r = parse_accept(Some("application/dicom+json;q=0"));
        assert!(negotiate_json(&r).is_err());
    }

    #[test]
    fn json_star() {
        assert!(negotiate_json(&parse_accept(None)).is_ok());
        assert!(negotiate_json(&parse_accept(Some(BROWSER))).is_ok());
        for h in [
            "application/dicom+json",
            "application/json",
            "application/*",
            "multipart/related; type=\"application/dicom+json\"",
        ] {
            assert!(negotiate_json(&parse_accept(Some(h))).is_ok(), "{h}");
        }
        assert!(
            negotiate_json(&parse_accept(Some(
                "multipart/related; type=application/dicom"
            )))
            .is_err()
        );
    }

    #[test]
    fn frames_octet_native() {
        for h in [DWC, "application/octet-stream"] {
            let p = frames(h, &src(LE, false, 16), 3);
            if h == DWC {
                let p = p.unwrap();
                assert!(!p.single_part && !p.byte_swap);
                assert_eq!(
                    p.part_content_type,
                    format!("{OCTET}; transfer-syntax={LE}")
                );
            }
        }
        let p = frames(DWC, &src(IMPLICIT, false, 8), 2).unwrap();
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={LE}")
        );
        assert!(!p.byte_swap);
    }

    #[test]
    fn frames_octet_big_endian_swaps() {
        let be = "1.2.840.10008.1.2.2";
        assert!(frames(DWC, &src(be, false, 16), 1).unwrap().byte_swap);
        assert!(frames(DWC, &src(be, false, 32), 1).unwrap().byte_swap);
        assert!(!frames(DWC, &src(be, false, 8), 1).unwrap().byte_swap);
        // transfer-syntax=* keeps it as stored, so no swap.
        let p = frames(OHIF, &src(be, false, 16), 1).unwrap();
        assert!(!p.byte_swap);
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={be}")
        );
    }

    #[test]
    fn frames_octet_encapsulated_406() {
        assert!(frames(DWC, &src(JPEG, true, 8), 1).is_err());
        assert!(frames("application/octet-stream", &src(JPEG, true, 8), 1).is_err());
    }

    #[test]
    fn frames_star_as_stored() {
        for h in [OHIF, OHIF_Q] {
            let p = frames(h, &src(JPEG, true, 8), 4).unwrap();
            assert!(!p.single_part);
            assert_eq!(
                p.part_content_type,
                format!("{OCTET}; transfer-syntax={JPEG}")
            );
        }
        let p = frames(BROWSER, &src(LE, false, 16), 1).unwrap();
        assert!(!p.single_part);
    }

    #[test]
    fn frames_specific_ts_match_and_mismatch() {
        let h =
            format!("multipart/related; type=\"application/octet-stream\"; transfer-syntax={JPEG}");
        assert!(frames(&h, &src(JPEG, true, 8), 1).is_ok());
        assert!(frames(&h, &src(LE, false, 8), 1).is_err());
    }

    #[test]
    fn frames_image_jpeg() {
        let p = frames(
            "multipart/related; type=\"image/jpeg\"",
            &src(JPEG, true, 8),
            2,
        )
        .unwrap();
        assert_eq!(
            p.part_content_type,
            format!("image/jpeg; transfer-syntax={JPEG}")
        );
        let h = format!("image/jpeg; transfer-syntax={JPEG}");
        assert!(frames(&h, &src(JPEG, true, 8), 1).unwrap().single_part);
        assert!(frames("image/jpeg", &src(LE, false, 8), 1).is_err());
        assert!(frames("image/jp2", &src(JPEG, true, 8), 1).is_err());
    }

    #[test]
    fn frames_image_jphc_wrong_ts_406() {
        let h = "multipart/related; type=image/jphc; transfer-syntax=1.2.840.10008.1.2.4.202";
        assert!(frames(h, &src(HTJ2K, true, 8), 1).is_err());
        assert!(
            frames(
                "multipart/related; type=image/jphc",
                &src(HTJ2K, true, 8),
                1
            )
            .is_ok()
        );
    }

    #[test]
    fn frames_bare_single_part_only_for_one() {
        let s = src(JPEG, true, 8);
        assert!(frames("image/jpeg", &s, 1).unwrap().single_part);
        assert!(frames("image/jpeg", &s, 2).is_err());
        // A later range can still serve it.
        let p = frames(
            "image/jpeg, multipart/related; type=image/jpeg;q=0.5",
            &s,
            2,
        )
        .unwrap();
        assert!(!p.single_part);
    }

    #[test]
    fn jphc_selects_copy() {
        let want = format!("image/jphc; transfer-syntax={RPCL}");
        for h in [
            "multipart/related; type=\"image/jphc\"".to_owned(),
            format!("multipart/related; type=image/jphc; transfer-syntax={RPCL}"),
            "multipart/related; type=image/jphc; transfer-syntax=1.2.840.10008.1.2.4.201"
                .to_owned(),
            "multipart/related; type=image/jphc; transfer-syntax=*".to_owned(),
        ] {
            let p = frames(&h, &copyable(false), 3).unwrap();
            assert!(p.use_copy && !p.single_part && !p.byte_swap, "{h}");
            assert_eq!(p.part_content_type, want, "{h}");
        }
        let p = frames("image/jphc", &copyable(false), 1).unwrap();
        assert!(p.use_copy && p.single_part);
        assert_eq!(p.part_content_type, want);
        // Another HTJ2K syntax is not what the copy holds.
        let h = "multipart/related; type=image/jphc; transfer-syntax=1.2.840.10008.1.2.4.203";
        assert!(frames(h, &copyable(false), 1).is_err());
        // A preferred range that cannot be served gives way to the next.
        let h = "multipart/related; type=image/jpeg, multipart/related; type=image/jphc;q=0.5";
        assert!(frames(h, &copyable(false), 1).unwrap().use_copy);
    }

    #[test]
    fn octet_202_selects_copy() {
        let h =
            format!("multipart/related; type=\"application/octet-stream\"; transfer-syntax={RPCL}");
        let p = frames(&h, &copyable(false), 2).unwrap();
        assert!(p.use_copy && !p.single_part);
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={RPCL}")
        );
        let h = format!("application/octet-stream; transfer-syntax={RPCL}");
        let p = frames(&h, &copyable(false), 1).unwrap();
        assert!(p.use_copy && p.single_part);
        // Without a copy, as today: the stored syntax must match.
        assert!(frames(&h, &src(LE, false, 16), 1).is_err());
        // Plain octet-stream stays native little-endian.
        let p = frames(DWC, &copyable(true), 1).unwrap();
        assert!(!p.use_copy);
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={LE}")
        );
    }

    #[test]
    fn wildcard_keeps_stored_by_default() {
        for h in [OHIF, OHIF_Q, "*/*", BROWSER] {
            let p = frames(h, &copyable(false), 1).unwrap();
            assert!(!p.use_copy, "{h}");
            assert_eq!(
                p.part_content_type,
                format!("{OCTET}; transfer-syntax={LE}"),
                "{h}"
            );
        }
        let p = negotiate_frames(&parse_accept(None), &copyable(false), 1).unwrap();
        assert!(!p.use_copy);
    }

    #[test]
    fn wildcard_with_htj2k_syntax_is_explicit() {
        for r in ["*/*", "image/*", "application/*"] {
            for ts in [RPCL, HTJ2K] {
                let h = format!("{r}; transfer-syntax={ts}");
                // Copy possible: served from the copy.
                let p = frames(&h, &copyable(false), 1).unwrap();
                assert!(p.use_copy, "{h}");
                // No copy: not acceptable, not "as stored".
                assert!(frames(&h, &src(LE, false, 16), 1).is_err(), "{h}");
                // A later range still gets its turn.
                let h2 = format!("{h}, */*;q=0.5");
                let p = frames(&h2, &src(LE, false, 16), 1).unwrap();
                assert!(!p.use_copy, "{h2}");
            }
        }
        // Stored in that syntax: as stored.
        let stored = src(RPCL, true, 16);
        let h = format!("*/*; transfer-syntax={RPCL}");
        assert!(!frames(&h, &stored, 1).unwrap().use_copy);
    }

    #[test]
    fn wildcard_prefers_copy_when_configured() {
        for h in [OHIF, OHIF_Q] {
            let p = frames(h, &copyable(true), 2).unwrap();
            assert!(p.use_copy, "{h}");
            assert_eq!(
                p.part_content_type,
                format!("{OCTET}; transfer-syntax={RPCL}")
            );
        }
        for p in [
            frames("*/*", &copyable(true), 2).unwrap(),
            negotiate_frames(&parse_accept(None), &copyable(true), 2).unwrap(),
            frames("image/*", &copyable(true), 2).unwrap(),
        ] {
            assert!(p.use_copy);
            assert_eq!(
                p.part_content_type,
                format!("image/jphc; transfer-syntax={RPCL}")
            );
        }
        // Not possible: as stored.
        let p = frames(OHIF, &src(LE, false, 16), 1).unwrap();
        assert!(!p.use_copy);
        // A specific stored syntax is still served as stored.
        let h =
            format!("multipart/related; type=\"application/octet-stream\"; transfer-syntax={LE}");
        assert!(!frames(&h, &copyable(true), 1).unwrap().use_copy);
    }

    #[test]
    fn jphc_without_copy_is_406() {
        // RGB or off: no copy.
        assert!(frames("multipart/related; type=image/jphc", &src(LE, false, 8), 1).is_err());
        let h =
            format!("multipart/related; type=\"application/octet-stream\"; transfer-syntax={RPCL}");
        assert!(frames(&h, &src(LE, false, 8), 1).is_err());
    }

    #[test]
    fn stored_htj2k_as_stored() {
        let stored = src(RPCL, true, 16);
        let p = frames("multipart/related; type=image/jphc", &stored, 1).unwrap();
        assert!(!p.use_copy);
        assert_eq!(
            p.part_content_type,
            format!("image/jphc; transfer-syntax={RPCL}")
        );
    }

    #[test]
    fn instances_star_and_absent_as_stored() {
        for h in [
            None,
            Some("*/*"),
            Some("multipart/related; type=\"application/dicom\""),
            Some("multipart/related; type=application/dicom; transfer-syntax=*"),
        ] {
            let p = negotiate_instances(&parse_accept(h), &[LE, JPEG], 2).unwrap();
            assert!(!p.single_part);
        }
        assert_eq!(
            instance_part_type(LE),
            format!("application/dicom; transfer-syntax={LE}")
        );
    }

    #[test]
    fn instances_specific_ts_mismatch_406() {
        let h = format!("multipart/related; type=\"application/dicom\"; transfer-syntax={LE}");
        let a = parse_accept(Some(&h));
        assert!(negotiate_instances(&a, &[LE], 1).is_ok());
        assert!(negotiate_instances(&a, &[LE, JPEG], 2).is_err());
        assert!(
            negotiate_instances(&parse_accept(Some("application/dicom+json")), &[LE], 1).is_err()
        );
    }

    #[test]
    fn instances_bare_dicom_single() {
        let a = parse_accept(Some("application/dicom"));
        assert!(negotiate_instances(&a, &[LE], 1).unwrap().single_part);
        assert!(negotiate_instances(&a, &[LE, LE], 2).is_err());
    }

    #[test]
    fn media_type_table() {
        let cases = [
            ("1.2.840.10008.1.2.4.50", "image/jpeg"),
            ("1.2.840.10008.1.2.4.51", "image/jpeg"),
            ("1.2.840.10008.1.2.4.57", "image/jpeg"),
            ("1.2.840.10008.1.2.4.70", "image/jpeg"),
            ("1.2.840.10008.1.2.4.80", "image/jls"),
            ("1.2.840.10008.1.2.4.81", "image/jls"),
            ("1.2.840.10008.1.2.4.90", "image/jp2"),
            ("1.2.840.10008.1.2.4.91", "image/jp2"),
            ("1.2.840.10008.1.2.4.201", "image/jphc"),
            ("1.2.840.10008.1.2.4.202", "image/jphc"),
            ("1.2.840.10008.1.2.4.203", "image/jphc"),
            ("1.2.840.10008.1.2.5", "image/dicom-rle"),
            ("1.2.840.10008.1.2.4.110", "image/jxl"),
            ("1.2.840.10008.1.2.4.111", "image/jxl"),
            ("1.2.840.10008.1.2.4.112", "image/jxl"),
        ];
        for (ts, mt) in cases {
            assert_eq!(media_type_for_ts(ts), Some(mt), "{ts}");
        }
        for ts in [
            IMPLICIT,
            LE,
            "1.2.840.10008.1.2.2",
            "1.2.840.10008.1.2.1.99",
        ] {
            assert_eq!(media_type_for_ts(ts), None);
        }
    }

    #[test]
    fn rendered_negotiation_single_and_multi() {
        assert!(negotiate_rendered(&parse_accept(None), 0).is_err());

        for h in [None, Some("*/*"), Some("image/*"), Some("image/jpeg")] {
            let p = negotiate_rendered(&parse_accept(h), 1).unwrap();
            assert_eq!(
                p,
                RenderedPlan {
                    single_part: true,
                    format: RenderedFormat::Jpeg,
                }
            );
            assert_eq!(p.format.mime_type(), "image/jpeg");
        }

        let p = negotiate_rendered(&parse_accept(Some("image/png")), 1).unwrap();
        assert_eq!(
            p,
            RenderedPlan {
                single_part: true,
                format: RenderedFormat::Png,
            }
        );
        assert_eq!(p.format.mime_type(), "image/png");

        let p = negotiate_rendered(
            &parse_accept(Some("multipart/related; type=\"image/png\"")),
            1,
        )
        .unwrap();
        assert_eq!(
            p,
            RenderedPlan {
                single_part: false,
                format: RenderedFormat::Png,
            }
        );

        let p = negotiate_rendered(
            &parse_accept(Some("multipart/related; type=\"image/jpeg\"")),
            3,
        )
        .unwrap();
        assert_eq!(
            p,
            RenderedPlan {
                single_part: false,
                format: RenderedFormat::Jpeg,
            }
        );

        // Multi-part count > 1 rejects bare single-part image/* essence, keeps wildcards/multipart.
        assert!(negotiate_rendered(&parse_accept(Some("image/jpeg")), 2).is_err());
        assert!(negotiate_rendered(&parse_accept(Some("image/png")), 2).is_err());
        let p = negotiate_rendered(&parse_accept(Some("image/png, */*;q=0.5")), 2).unwrap();
        assert_eq!(
            p,
            RenderedPlan {
                single_part: false,
                format: RenderedFormat::Jpeg,
            }
        );

        // q-value priority and q=0 exclusion.
        let p = negotiate_rendered(&parse_accept(Some("image/jpeg;q=0.7, image/png;q=0.9")), 1)
            .unwrap();
        assert_eq!(p.format, RenderedFormat::Png);

        assert!(negotiate_rendered(&parse_accept(Some("image/jpeg;q=0")), 1).is_err());
        assert!(negotiate_rendered(&parse_accept(Some("application/dicom+json")), 1).is_err());
        assert!(negotiate_rendered(&parse_accept(Some("multipart/related")), 1).is_err());
    }

    #[test]
    fn transcode_rle_jpeg_htj2k_lossy_and_native() {
        let mut native = FrameSource::new(LE, false, 16);
        native.can_transcode_rle = true;
        native.can_transcode_jpeg = true;
        native.can_transcode_htj2k_lossy = true;

        // RLE transcode
        let p = frames("image/dicom-rle", &native, 1).unwrap();
        assert!(p.single_part && !p.use_copy && !p.byte_swap);
        assert_eq!(p.transcode_to, Some(RLE));
        assert_eq!(
            p.part_content_type,
            format!("image/dicom-rle; transfer-syntax={RLE}")
        );

        // JPEG baseline transcode
        let p = frames("multipart/related; type=\"image/jpeg\"", &native, 2).unwrap();
        assert!(!p.single_part && !p.use_copy);
        assert_eq!(p.transcode_to, Some(JPEG_BASELINE));
        assert_eq!(
            p.part_content_type,
            format!("image/jpeg; transfer-syntax={JPEG_BASELINE}")
        );
        // Non-baseline JPEG is not transcoded when stored is native.
        assert!(
            frames(
                "image/jpeg; transfer-syntax=1.2.840.10008.1.2.4.70",
                &native,
                1
            )
            .is_err()
        );

        // HTJ2K lossy requires explicit .203 transfer syntax.
        assert!(frames("image/jphc", &native, 1).is_err());
        let p = frames(
            &format!("image/jphc; transfer-syntax={HTJ2K_LOSSY}"),
            &native,
            1,
        )
        .unwrap();
        assert!(p.single_part);
        assert_eq!(p.transcode_to, Some(HTJ2K_LOSSY));
        assert_eq!(
            p.part_content_type,
            format!("image/jphc; transfer-syntax={HTJ2K_LOSSY}")
        );

        let p = frames(&format!("*/*; transfer-syntax={HTJ2K_LOSSY}"), &native, 2).unwrap();
        assert!(!p.single_part);
        assert_eq!(p.transcode_to, Some(HTJ2K_LOSSY));
        assert_eq!(
            p.part_content_type,
            format!("image/jphc; transfer-syntax={HTJ2K_LOSSY}")
        );

        let p = frames(
            &format!("application/octet-stream; transfer-syntax={HTJ2K_LOSSY}"),
            &native,
            1,
        )
        .unwrap();
        assert_eq!(p.transcode_to, Some(HTJ2K_LOSSY));
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={HTJ2K_LOSSY}")
        );

        // Wildcard */* without explicit ts still serves stored without transcoding.
        let p = frames("*/*", &native, 1).unwrap();
        assert_eq!(p.transcode_to, None);
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={LE}")
        );

        // Encapsulated -> native decode.
        let mut enc = FrameSource::new(JPEG, true, 8);
        enc.can_decode_to_native = true;
        enc.can_transcode_rle = true;
        // Passthrough takes priority when stored already satisfies request.
        let p = frames("image/jpeg", &enc, 1).unwrap();
        assert_eq!(p.transcode_to, None);
        let p = frames(OHIF, &enc, 1).unwrap();
        assert_eq!(p.transcode_to, None);
        // Plain octet-stream or explicit LE decodes to native LE.
        let p = frames(DWC, &enc, 2).unwrap();
        assert_eq!(p.transcode_to, Some(LE_EXPLICIT));
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={LE_EXPLICIT}")
        );
        let p = frames(
            &format!("application/octet-stream; transfer-syntax={LE_EXPLICIT}"),
            &enc,
            1,
        )
        .unwrap();
        assert_eq!(p.transcode_to, Some(LE_EXPLICIT));
        // Encapsulated JPEG -> RLE transcode.
        let p = frames("image/dicom-rle", &enc, 1).unwrap();
        assert_eq!(p.transcode_to, Some(RLE));

        // Copy has priority over lossy HTJ2K transcode for plain image/jphc,
        // while explicit .203 uses lossy transcode.
        let mut both = copyable(false);
        both.can_transcode_htj2k_lossy = true;
        let p = frames("image/jphc", &both, 1).unwrap();
        assert!(p.use_copy);
        assert_eq!(p.transcode_to, None);
        let p = frames(
            &format!("image/jphc; transfer-syntax={HTJ2K_LOSSY}"),
            &both,
            1,
        )
        .unwrap();
        assert!(!p.use_copy);
        assert_eq!(p.transcode_to, Some(HTJ2K_LOSSY));
    }

    #[test]
    fn transcode_jpegls_lossless_and_near_lossless() {
        // When flags are false (the default), JPEG-LS transcoding is 406.
        let native_off = FrameSource::new(LE, false, 16);
        assert!(!native_off.can_transcode_jpegls_lossless);
        assert!(!native_off.can_transcode_jpegls_near_lossless);
        for h in [
            "image/jls".to_owned(),
            "multipart/related; type=image/jls".to_owned(),
            format!("image/jls; transfer-syntax={JPEGLS_LOSSLESS}"),
            format!("image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            format!("application/octet-stream; transfer-syntax={JPEGLS_LOSSLESS}"),
            format!("application/octet-stream; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            format!("*/*; transfer-syntax={JPEGLS_LOSSLESS}"),
            format!("*/*; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
        ] {
            assert!(frames(&h, &native_off, 1).is_err(), "{h}");
        }

        // JPEG-LS Lossless enabled only.
        let mut lossless_only = FrameSource::new(LE, false, 16);
        lossless_only.can_transcode_jpegls_lossless = true;

        for h in [
            "image/jls".to_owned(),
            "image/jls; transfer-syntax=*".to_owned(),
            format!("image/jls; transfer-syntax={JPEGLS_LOSSLESS}"),
        ] {
            let p = frames(&h, &lossless_only, 1).unwrap();
            assert!(p.single_part && !p.use_copy && !p.byte_swap, "{h}");
            assert_eq!(p.transcode_to, Some(JPEGLS_LOSSLESS), "{h}");
            assert_eq!(
                p.part_content_type,
                format!("image/jls; transfer-syntax={JPEGLS_LOSSLESS}"),
                "{h}"
            );
        }

        let p = frames("multipart/related; type=\"image/jls\"", &lossless_only, 2).unwrap();
        assert!(!p.single_part && !p.use_copy);
        assert_eq!(p.transcode_to, Some(JPEGLS_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("image/jls; transfer-syntax={JPEGLS_LOSSLESS}")
        );

        let p = frames(
            &format!("application/octet-stream; transfer-syntax={JPEGLS_LOSSLESS}"),
            &lossless_only,
            1,
        )
        .unwrap();
        assert!(p.single_part);
        assert_eq!(p.transcode_to, Some(JPEGLS_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={JPEGLS_LOSSLESS}")
        );

        let p = frames(
            &format!("*/*; transfer-syntax={JPEGLS_LOSSLESS}"),
            &lossless_only,
            2,
        )
        .unwrap();
        assert!(!p.single_part);
        assert_eq!(p.transcode_to, Some(JPEGLS_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("image/jls; transfer-syntax={JPEGLS_LOSSLESS}")
        );

        let p = frames(
            &format!("application/*; transfer-syntax={JPEGLS_LOSSLESS}"),
            &lossless_only,
            2,
        )
        .unwrap();
        assert_eq!(p.transcode_to, Some(JPEGLS_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={JPEGLS_LOSSLESS}")
        );

        // Near-lossless is still 406 when only lossless is enabled.
        assert!(
            frames(
                &format!("image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
                &lossless_only,
                1
            )
            .is_err()
        );
        assert!(
            frames(
                &format!("application/octet-stream; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
                &lossless_only,
                1
            )
            .is_err()
        );

        // JPEG-LS Near-Lossless enabled only: requires explicit .81 transfer syntax.
        let mut near_only = FrameSource::new(LE, false, 16);
        near_only.can_transcode_jpegls_near_lossless = true;

        assert!(frames("image/jls", &near_only, 1).is_err());
        assert!(frames("image/jls; transfer-syntax=*", &near_only, 1).is_err());

        let p = frames(
            &format!("image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            &near_only,
            1,
        )
        .unwrap();
        assert!(p.single_part && !p.use_copy);
        assert_eq!(p.transcode_to, Some(JPEGLS_NEAR_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}")
        );

        let p = frames(
            &format!("multipart/related; type=image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            &near_only,
            3,
        )
        .unwrap();
        assert!(!p.single_part);
        assert_eq!(p.transcode_to, Some(JPEGLS_NEAR_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}")
        );

        let p = frames(
            &format!("application/octet-stream; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            &near_only,
            1,
        )
        .unwrap();
        assert_eq!(p.transcode_to, Some(JPEGLS_NEAR_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={JPEGLS_NEAR_LOSSLESS}")
        );

        let p = frames(
            &format!("*/*; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            &near_only,
            2,
        )
        .unwrap();
        assert_eq!(p.transcode_to, Some(JPEGLS_NEAR_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}")
        );

        let p = frames(
            &format!("application/*; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            &near_only,
            2,
        )
        .unwrap();
        assert_eq!(p.transcode_to, Some(JPEGLS_NEAR_LOSSLESS));
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={JPEGLS_NEAR_LOSSLESS}")
        );

        // Stored matching syntax takes priority over transcoding.
        let mut stored_lossless = FrameSource::new(JPEGLS_LOSSLESS, true, 16);
        stored_lossless.can_transcode_jpegls_lossless = true;
        stored_lossless.can_transcode_jpegls_near_lossless = true;
        let p = frames("image/jls", &stored_lossless, 1).unwrap();
        assert_eq!(p.transcode_to, None);
        assert_eq!(
            p.part_content_type,
            format!("image/jls; transfer-syntax={JPEGLS_LOSSLESS}")
        );
        let p = frames(
            &format!("application/octet-stream; transfer-syntax={JPEGLS_LOSSLESS}"),
            &stored_lossless,
            1,
        )
        .unwrap();
        assert_eq!(p.transcode_to, None);
        // Stored .80 can still transcode to .81 when requested explicitly.
        let p = frames(
            &format!("image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            &stored_lossless,
            1,
        )
        .unwrap();
        assert_eq!(p.transcode_to, Some(JPEGLS_NEAR_LOSSLESS));

        let mut stored_near = FrameSource::new(JPEGLS_NEAR_LOSSLESS, true, 16);
        stored_near.can_transcode_jpegls_lossless = true;
        stored_near.can_transcode_jpegls_near_lossless = true;
        let p = frames("image/jls", &stored_near, 1).unwrap();
        assert_eq!(p.transcode_to, None);
        assert_eq!(
            p.part_content_type,
            format!("image/jls; transfer-syntax={JPEGLS_NEAR_LOSSLESS}")
        );
        // Stored .81 can still transcode to .80 when requested explicitly.
        let p = frames(
            &format!("image/jls; transfer-syntax={JPEGLS_LOSSLESS}"),
            &stored_near,
            1,
        )
        .unwrap();
        assert_eq!(p.transcode_to, Some(JPEGLS_LOSSLESS));

        // HTJ2K copy priority preserved for wildcard / image/jphc.
        let mut with_copy = copyable(true);
        with_copy.can_transcode_jpegls_lossless = true;
        with_copy.can_transcode_jpegls_near_lossless = true;
        let p = frames("*/*", &with_copy, 1).unwrap();
        assert!(p.use_copy);
        assert_eq!(p.transcode_to, None);
        let p = frames("image/jls", &with_copy, 1).unwrap();
        assert!(!p.use_copy);
        assert_eq!(p.transcode_to, Some(JPEGLS_LOSSLESS));
        let p = frames(
            &format!("*/*; transfer-syntax={JPEGLS_NEAR_LOSSLESS}"),
            &with_copy,
            1,
        )
        .unwrap();
        assert!(!p.use_copy);
        assert_eq!(p.transcode_to, Some(JPEGLS_NEAR_LOSSLESS));
    }

    #[test]
    fn frames_j2k_part1_lossless_and_lossy() {
        const J2K_LOSSLESS: &str = "1.2.840.10008.1.2.4.90";
        const J2K_LOSSY: &str = "1.2.840.10008.1.2.4.91";

        for (ts, other) in [(J2K_LOSSLESS, J2K_LOSSY), (J2K_LOSSY, J2K_LOSSLESS)] {
            let s = src(ts, true, 16);

            // Bare and multipart image/jp2 negotiation.
            let p = frames("image/jp2", &s, 1).unwrap();
            assert!(p.single_part && !p.byte_swap && !p.use_copy);
            assert_eq!(p.transcode_to, None);
            assert_eq!(
                p.part_content_type,
                format!("image/jp2; transfer-syntax={ts}")
            );
            assert!(frames("image/jp2", &s, 2).is_err());

            for h in [
                "multipart/related; type=\"image/jp2\"".to_owned(),
                "multipart/related; type=image/jp2; transfer-syntax=*".to_owned(),
                format!("multipart/related; type=image/jp2; transfer-syntax={ts}"),
                "*/*".to_owned(),
                format!("*/*; transfer-syntax={ts}"),
            ] {
                let p = frames(&h, &s, 2).unwrap();
                assert!(!p.single_part && !p.byte_swap && !p.use_copy, "{h}");
                assert_eq!(p.transcode_to, None, "{h}");
                assert_eq!(
                    p.part_content_type,
                    format!("image/jp2; transfer-syntax={ts}"),
                    "{h}"
                );
            }

            // Octet-stream with wildcard or explicit stored TS.
            for h in [
                OHIF.to_owned(),
                format!("multipart/related; type=application/octet-stream; transfer-syntax={ts}"),
            ] {
                let p = frames(&h, &s, 2).unwrap();
                assert!(!p.single_part && !p.byte_swap && !p.use_copy, "{h}");
                assert_eq!(p.transcode_to, None, "{h}");
                assert_eq!(
                    p.part_content_type,
                    format!("{OCTET}; transfer-syntax={ts}"),
                    "{h}"
                );
            }

            // Mismatched TS or wrong image media type -> 406.
            assert!(
                frames(
                    &format!("multipart/related; type=image/jp2; transfer-syntax={other}"),
                    &s,
                    1
                )
                .is_err()
            );
            assert!(
                frames(
                    &format!("application/octet-stream; transfer-syntax={other}"),
                    &s,
                    1
                )
                .is_err()
            );
            assert!(frames(&format!("*/*; transfer-syntax={other}"), &s, 1).is_err());
            assert!(frames("image/jpeg", &s, 1).is_err());

            // Plain octet-stream requires decode-to-native capability.
            assert!(frames(DWC, &s, 1).is_err());
            let mut decodable = src(ts, true, 16);
            decodable.can_decode_to_native = true;
            let p = frames(DWC, &decodable, 2).unwrap();
            assert!(!p.single_part);
            assert_eq!(p.transcode_to, Some(LE_EXPLICIT));
            assert_eq!(
                p.part_content_type,
                format!("{OCTET}; transfer-syntax={LE_EXPLICIT}")
            );

            // Instance negotiation.
            let h = format!("multipart/related; type=\"application/dicom\"; transfer-syntax={ts}");
            assert!(negotiate_instances(&parse_accept(Some(&h)), &[ts], 1).is_ok());
            assert!(negotiate_instances(&parse_accept(Some(&h)), &[other], 1).is_err());
        }
    }

    #[test]
    fn frames_jpeg_lossless_57_and_70() {
        const JPEG_LL_14: &str = "1.2.840.10008.1.2.4.57";
        const JPEG_LL_SV1: &str = "1.2.840.10008.1.2.4.70";

        for (ts, other) in [(JPEG_LL_14, JPEG_LL_SV1), (JPEG_LL_SV1, JPEG_LL_14)] {
            let s = src(ts, true, 16);

            // Bare and multipart image/jpeg negotiation.
            let p = frames("image/jpeg", &s, 1).unwrap();
            assert!(p.single_part && !p.byte_swap && !p.use_copy);
            assert_eq!(p.transcode_to, None);
            assert_eq!(
                p.part_content_type,
                format!("image/jpeg; transfer-syntax={ts}")
            );
            assert!(frames("image/jpeg", &s, 2).is_err());

            for h in [
                "multipart/related; type=\"image/jpeg\"".to_owned(),
                "multipart/related; type=image/jpeg; transfer-syntax=*".to_owned(),
                format!("multipart/related; type=image/jpeg; transfer-syntax={ts}"),
                "*/*".to_owned(),
                format!("*/*; transfer-syntax={ts}"),
            ] {
                let p = frames(&h, &s, 2).unwrap();
                assert!(!p.single_part && !p.byte_swap && !p.use_copy, "{h}");
                assert_eq!(p.transcode_to, None, "{h}");
                assert_eq!(
                    p.part_content_type,
                    format!("image/jpeg; transfer-syntax={ts}"),
                    "{h}"
                );
            }

            // Octet-stream with wildcard or explicit stored TS.
            for h in [
                OHIF.to_owned(),
                format!("multipart/related; type=application/octet-stream; transfer-syntax={ts}"),
            ] {
                let p = frames(&h, &s, 2).unwrap();
                assert!(!p.single_part && !p.byte_swap && !p.use_copy, "{h}");
                assert_eq!(p.transcode_to, None, "{h}");
                assert_eq!(
                    p.part_content_type,
                    format!("{OCTET}; transfer-syntax={ts}"),
                    "{h}"
                );
            }

            // Mismatched TS or wrong media type -> 406.
            for wrong in [other, JPEG_BASELINE] {
                assert!(
                    frames(
                        &format!("multipart/related; type=image/jpeg; transfer-syntax={wrong}"),
                        &s,
                        1
                    )
                    .is_err()
                );
                assert!(frames(&format!("*/*; transfer-syntax={wrong}"), &s, 1).is_err());
            }
            assert!(frames("image/jp2", &s, 1).is_err());

            // Passthrough takes priority over baseline JPEG transcoding for plain image/jpeg,
            // while explicit .50 triggers transcoding when enabled.
            let mut transcoder = src(ts, true, 16);
            transcoder.can_transcode_jpeg = true;
            transcoder.can_decode_to_native = true;

            let p = frames("image/jpeg", &transcoder, 1).unwrap();
            assert_eq!(p.transcode_to, None);
            assert_eq!(
                p.part_content_type,
                format!("image/jpeg; transfer-syntax={ts}")
            );

            let p = frames(
                &format!("image/jpeg; transfer-syntax={JPEG_BASELINE}"),
                &transcoder,
                1,
            )
            .unwrap();
            assert_eq!(p.transcode_to, Some(JPEG_BASELINE));
            assert_eq!(
                p.part_content_type,
                format!("image/jpeg; transfer-syntax={JPEG_BASELINE}")
            );

            // Plain octet-stream decodes to native LE when enabled.
            assert!(frames(DWC, &s, 1).is_err());
            let p = frames(DWC, &transcoder, 2).unwrap();
            assert_eq!(p.transcode_to, Some(LE_EXPLICIT));
            assert_eq!(
                p.part_content_type,
                format!("{OCTET}; transfer-syntax={LE_EXPLICIT}")
            );

            // Instance negotiation.
            let h = format!("multipart/related; type=\"application/dicom\"; transfer-syntax={ts}");
            assert!(negotiate_instances(&parse_accept(Some(&h)), &[ts], 1).is_ok());
            assert!(negotiate_instances(&parse_accept(Some(&h)), &[other], 1).is_err());
        }
    }

    #[test]
    fn frames_deflated_explicit_le() {
        const DEFLATED_LE: &str = "1.2.840.10008.1.2.1.99";
        let s = src(DEFLATED_LE, false, 16);

        // Plain octet-stream (uncompressed) serves native Explicit VR Little Endian without byte swap.
        let p = frames(DWC, &s, 2).unwrap();
        assert!(!p.single_part && !p.byte_swap && !p.use_copy);
        assert_eq!(p.transcode_to, None);
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={LE_EXPLICIT}")
        );

        let p = frames("application/octet-stream", &s, 1).unwrap();
        assert!(p.single_part && !p.byte_swap && !p.use_copy);
        assert_eq!(p.transcode_to, None);
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={LE_EXPLICIT}")
        );

        // Explicit .99 or wildcard serves application/octet-stream as stored.
        for h in [
            OHIF.to_owned(),
            "*/*".to_owned(),
            format!("*/*; transfer-syntax={DEFLATED_LE}"),
            format!(
                "multipart/related; type=application/octet-stream; transfer-syntax={DEFLATED_LE}"
            ),
        ] {
            let p = frames(&h, &s, 2).unwrap();
            assert!(!p.single_part && !p.byte_swap && !p.use_copy, "{h}");
            assert_eq!(p.transcode_to, None, "{h}");
            assert_eq!(
                p.part_content_type,
                format!("{OCTET}; transfer-syntax={DEFLATED_LE}"),
                "{h}"
            );
        }

        let p = frames(
            &format!("application/octet-stream; transfer-syntax={DEFLATED_LE}"),
            &s,
            1,
        )
        .unwrap();
        assert!(p.single_part && !p.byte_swap && !p.use_copy);
        assert_eq!(
            p.part_content_type,
            format!("{OCTET}; transfer-syntax={DEFLATED_LE}")
        );

        // Encapsulated media types or mismatched explicit TS -> 406.
        assert!(frames("image/jp2", &s, 1).is_err());
        assert!(frames("image/jpeg", &s, 1).is_err());
        assert!(
            frames(
                "application/octet-stream; transfer-syntax=1.2.840.10008.1.2.4.90",
                &s,
                1
            )
            .is_err()
        );

        // Instance negotiation.
        let h =
            format!("multipart/related; type=\"application/dicom\"; transfer-syntax={DEFLATED_LE}");
        assert!(negotiate_instances(&parse_accept(Some(&h)), &[DEFLATED_LE], 1).is_ok());
        assert!(negotiate_instances(&parse_accept(Some(&h)), &[LE], 1).is_err());
    }
}
