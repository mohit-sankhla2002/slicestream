//! DICOM PS3.15 de-identification and copy-on-write tag modification.
//!
//! Implements the DICOM PS3.15 Basic Application Level Confidentiality Profile
//! with optional profile flags (`retain_longitudinal_modified_dates`,
//! `retain_safe_private`, `retain_device_identity`), explicit tag overrides
//! (`keep_tags`, `replace_tags`, `remove_tags`), deterministic per-job UID
//! remapping ([`UidMap`]), and targeted copy-on-write tag modification
//! ([`modify_dicom_bytes`]).

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, Hasher};
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use dicom_core::dictionary::{DataDictionary, DataDictionaryEntry, TagRange};
use dicom_core::{DataElement, DicomValue, PrimitiveValue, Tag, VR};
use dicom_dictionary_std::{StandardDataDictionary, tags, uids as std_uids};
use dicom_object::{FileMetaTableBuilder, InMemDicomObject};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// Monotonic counter mixed into [`UidMap::new`] seeds so two maps created in
/// the same nanosecond never share a seed.
static SEED_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Options controlling DICOM PS3.15 anonymization.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct AnonymizeOptions {
    /// Retain dates/times after applying a consistent per-job date shift
    /// (PS3.15 Retain Longitudinal Temporal Information Modified Dates Option).
    #[serde(alias = "retain_longitudinal_modified_dates")]
    pub retain_longitudinal_modified_dates: bool,
    /// Retain non-PN private attributes (PS3.15 Retain Safe Private Option).
    #[serde(alias = "retain_safe_private")]
    pub retain_safe_private: bool,
    /// Retain device identity attributes such as StationName, Manufacturer,
    /// ManufacturerModelName, DeviceSerialNumber, and SoftwareVersions
    /// (PS3.15 Retain Device Identity Option).
    #[serde(alias = "retain_device_identity")]
    pub retain_device_identity: bool,
    /// Tags to preserve untouched (DICOM keyword like `"InstitutionName"` or
    /// hex tag like `"00080080"` / `"(0008,0080)"`).
    #[serde(alias = "keep_tags")]
    pub keep_tags: Vec<String>,
    /// Tags to set or overwrite after profile de-identification.
    #[serde(alias = "replace_tags")]
    pub replace_tags: BTreeMap<String, String>,
    /// Tags to unconditionally remove in addition to profile removals.
    #[serde(alias = "remove_tags")]
    pub remove_tags: Vec<String>,
    /// Optional custom DICOM UID root prefix (defaults to `"2.25"`).
    #[serde(alias = "uid_root")]
    pub uid_root: Option<String>,
}

impl AnonymizeOptions {
    /// Validate all tag specifiers and the optional `uid_root`.
    pub fn validate(&self) -> Result<()> {
        for spec in &self.keep_tags {
            parse_tag_spec(spec)?;
        }
        for spec in self.replace_tags.keys() {
            parse_tag_spec(spec)?;
        }
        for spec in &self.remove_tags {
            parse_tag_spec(spec)?;
        }
        if let Some(root) = &self.uid_root {
            validate_uid_root(root)?;
        }
        Ok(())
    }
}

/// Deterministic per-job mapping from original DICOM UIDs to fresh valid
/// `2.25.<u128>` (or `<uid_root>.<digits>`) DICOM UIDs.
///
/// Sharing one `UidMap` across all instances of a study preserves the
/// Study -> Series -> Instance hierarchy as well as `FrameOfReferenceUID` and
/// nested `ReferencedSOPInstanceUID` links.
#[derive(Debug, Clone)]
pub struct UidMap {
    seed: u128,
    uid_root: Option<String>,
    map: BTreeMap<String, String>,
    empty_counter: u64,
}

impl Default for UidMap {
    fn default() -> Self {
        Self::new()
    }
}

impl UidMap {
    /// Create a new job-scoped `UidMap` with a fresh unpredictable seed.
    pub fn new() -> Self {
        Self::with_seed(fresh_seed())
    }

    /// Create a `UidMap` with an explicit deterministic seed (useful for tests
    /// or reproducible pipelines).
    pub fn with_seed(seed: u128) -> Self {
        Self {
            seed,
            uid_root: None,
            map: BTreeMap::new(),
            empty_counter: 0,
        }
    }

    /// Create a `UidMap` with a fresh seed and a validated custom UID root.
    pub fn with_root(root: impl AsRef<str>) -> Result<Self> {
        let normalized = validate_uid_root(root.as_ref())?;
        Ok(Self {
            seed: fresh_seed(),
            uid_root: Some(normalized),
            map: BTreeMap::new(),
            empty_counter: 0,
        })
    }

    /// Create a `UidMap` configured from [`AnonymizeOptions`].
    pub fn for_options(opts: &AnonymizeOptions) -> Result<Self> {
        match &opts.uid_root {
            Some(root) => Self::with_root(root),
            None => Ok(Self::new()),
        }
    }

    /// Map `original` to its deterministic replacement UID within this job.
    pub fn map_uid(&mut self, original: &str) -> String {
        self.map_uid_with_root(original, None)
    }

    /// Map `original` to its deterministic replacement UID, optionally
    /// overriding the UID root prefix for newly generated mappings.
    pub fn map_uid_with_root(&mut self, original: &str, uid_root: Option<&str>) -> String {
        let key = trim_dicom_uid(original);
        if key.is_empty() {
            self.empty_counter += 1;
            let synth = format!("__empty__{}", self.empty_counter);
            return self.generate_uid(&synth, uid_root);
        }
        if let Some(existing) = self.map.get(key) {
            return existing.clone();
        }
        let mapped = self.generate_uid(key, uid_root);
        self.map.insert(key.to_owned(), mapped.clone());
        mapped
    }

    /// Look up the replacement UID for `original`, if already mapped.
    pub fn get(&self, original: &str) -> Option<&str> {
        self.map.get(trim_dicom_uid(original)).map(String::as_str)
    }

    /// All UID mappings recorded so far (`original -> replacement`).
    pub fn mappings(&self) -> &BTreeMap<String, String> {
        &self.map
    }

    /// Number of unique UIDs mapped so far.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether no UIDs have been mapped yet.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Consistent negative day offset (in `[-3650, -365]`) derived from this
    /// job's seed for longitudinal modified dates.
    pub fn date_shift_days(&self) -> i32 {
        let span = 3650 - 365 + 1;
        let offset = (self.seed % (span as u128)) as i32;
        -(365 + offset)
    }

    fn generate_uid(&self, key: &str, uid_root: Option<&str>) -> String {
        let root = uid_root
            .map(|r| r.trim().trim_end_matches('.'))
            .filter(|r| !r.is_empty())
            .or(self.uid_root.as_deref());

        let mut attempt = 0u64;
        loop {
            let val = derive_u128(self.seed, key, attempt);
            let candidate = match root {
                None | Some("2.25") => {
                    // Format as RFC 4122 UUIDv4-structured 128-bit integer
                    // under the standard 2.25 joint-iso-itu-t UUID arc.
                    let uuid_int = (val & !(0xF000u128 << 64) & !(0xC000u128 << 48))
                        | (0x4000u128 << 64)
                        | (0x8000u128 << 48);
                    format!("2.25.{uuid_int}")
                }
                Some(prefix) => {
                    let max_digits = 64usize.saturating_sub(prefix.len() + 1);
                    let suffix = format_decimal_bounded(val, max_digits);
                    format!("{prefix}.{suffix}")
                }
            };
            // Guard against the vanishingly unlikely collision with an
            // existing mapped value.
            if !self.map.values().any(|v| v == &candidate) {
                return candidate;
            }
            attempt += 1;
        }
    }
}

/// Anonymize a DICOM Part-10 object according to the DICOM PS3.15 Basic
/// Application Level Confidentiality Profile and `opts`.
///
/// The original bytes are never mutated; returns a freshly serialized valid
/// DICOM Part-10 byte vector.
pub fn anonymize_dicom_bytes(
    bytes: &[u8],
    opts: &AnonymizeOptions,
    uids: &mut UidMap,
) -> Result<Vec<u8>> {
    opts.validate()?;

    let keep_set = parse_tag_set(&opts.keep_tags)?;
    let remove_set = parse_tag_set(&opts.remove_tags)?;
    let replace_map = parse_replace_map(&opts.replace_tags)?;
    let normalized_root = match &opts.uid_root {
        Some(r) => Some(validate_uid_root(r)?),
        None => None,
    };

    let file = dicom_object::from_reader(Cursor::new(bytes)).map_err(|e| Error::Dicom {
        path: PathBuf::from("<memory>"),
        message: e.to_string(),
    })?;
    let meta = file.meta().clone();
    let mut obj = file.into_inner();

    let ctx = AnonContext {
        opts,
        keep_set: &keep_set,
        remove_set: &remove_set,
        uid_root: normalized_root.as_deref(),
        date_shift_days: uids.date_shift_days(),
    };
    anonymize_object(&mut obj, &ctx, uids);

    // Ensure required PS3.15 de-identification indicator tags are set.
    obj.put(DataElement::new(
        tags::PATIENT_IDENTITY_REMOVED,
        VR::CS,
        PrimitiveValue::from("YES"),
    ));
    obj.put(DataElement::new(
        tags::DEIDENTIFICATION_METHOD,
        VR::LO,
        PrimitiveValue::from(deidentification_method_string(opts)),
    ));

    // Apply explicit caller replacements last so they always win.
    apply_replacements(&mut obj, &replace_map)?;

    // Ensure the top-level structural UIDs exist (if present in source, they
    // were already remapped or replaced).
    let sop_uid = element_str(&obj, tags::SOP_INSTANCE_UID)
        .unwrap_or_else(|| uids.map_uid_with_root("", normalized_root.as_deref()));
    let sop_class_uid = element_str(&obj, tags::SOP_CLASS_UID)
        .unwrap_or_else(|| trim_dicom_uid(&meta.media_storage_sop_class_uid).to_owned());

    let mut meta_builder = FileMetaTableBuilder::new()
        .transfer_syntax(trim_dicom_uid(meta.transfer_syntax()))
        .media_storage_sop_class_uid(sop_class_uid)
        .media_storage_sop_instance_uid(sop_uid);
    if opts.retain_device_identity
        && let Some(ae) = &meta.source_application_entity_title
    {
        let trimmed = trim_dicom_uid(ae);
        if !trimmed.is_empty() {
            meta_builder = meta_builder.source_application_entity_title(trimmed);
        }
    }

    serialize_part10(obj, meta_builder)
}

/// Modify selected tags in a DICOM Part-10 object copy-on-write with fresh UIDs.
///
/// Structural UIDs (`StudyInstanceUID`, `SeriesInstanceUID`, `SOPInstanceUID`,
/// `FrameOfReferenceUID`, and nested referenced UIDs) are remapped through
/// `uids` so modified copies never overwrite the original study. Any tag
/// present in `replace` overrides the remapped or original value; any tag in
/// `remove` is stripped.
pub fn modify_dicom_bytes(
    bytes: &[u8],
    replace: &BTreeMap<String, String>,
    remove: &[String],
    uids: &mut UidMap,
) -> Result<Vec<u8>> {
    let remove_set = parse_tag_set(remove)?;
    let replace_map = parse_replace_map(replace)?;

    let file = dicom_object::from_reader(Cursor::new(bytes)).map_err(|e| Error::Dicom {
        path: PathBuf::from("<memory>"),
        message: e.to_string(),
    })?;
    let meta = file.meta().clone();
    let mut obj = file.into_inner();

    // Remap structural UIDs recursively and apply removals.
    modify_object(&mut obj, &remove_set, uids);

    // Apply explicit tag replacements at top level.
    apply_replacements(&mut obj, &replace_map)?;

    let sop_uid = element_str(&obj, tags::SOP_INSTANCE_UID).unwrap_or_else(|| uids.map_uid(""));
    let sop_class_uid = element_str(&obj, tags::SOP_CLASS_UID)
        .unwrap_or_else(|| trim_dicom_uid(&meta.media_storage_sop_class_uid).to_owned());

    let mut meta_builder = FileMetaTableBuilder::new()
        .transfer_syntax(trim_dicom_uid(meta.transfer_syntax()))
        .media_storage_sop_class_uid(sop_class_uid)
        .media_storage_sop_instance_uid(sop_uid);
    if let Some(ae) = &meta.source_application_entity_title {
        let trimmed = trim_dicom_uid(ae);
        if !trimmed.is_empty() {
            meta_builder = meta_builder.source_application_entity_title(trimmed);
        }
    }

    serialize_part10(obj, meta_builder)
}

/// Parse a DICOM tag specifier: keyword (e.g. `"PatientName"`), 8-digit hex
/// (`"00100010"`), or grouped hex (`"(0010,0010)"`, `"0010,0010"`, `"0010:0010"`).
pub fn parse_tag_spec(spec: &str) -> Result<Tag> {
    let s = spec.trim();
    if s.is_empty() {
        return Err(Error::Unsupported("empty DICOM tag specifier".into()));
    }
    // Check 8-digit hex `GGGGEEEE`.
    if s.len() == 8
        && s.bytes().all(|b| b.is_ascii_hexdigit())
        && let (Ok(g), Ok(e)) = (
            u16::from_str_radix(&s[..4], 16),
            u16::from_str_radix(&s[4..], 16),
        )
    {
        return Ok(Tag(g, e));
    }
    // Check `(GGGG,EEEE)`, `GGGG,EEEE`, or `GGGG:EEEE`.
    let stripped = s
        .strip_prefix('(')
        .and_then(|inner| inner.strip_suffix(')'))
        .unwrap_or(s);
    if let Some((g_str, e_str)) = stripped
        .split_once(',')
        .or_else(|| stripped.split_once(':'))
    {
        let g_str = g_str.trim();
        let e_str = e_str.trim();
        if g_str.len() == 4
            && e_str.len() == 4
            && g_str.bytes().all(|b| b.is_ascii_hexdigit())
            && e_str.bytes().all(|b| b.is_ascii_hexdigit())
            && let (Ok(g), Ok(e)) = (
                u16::from_str_radix(g_str, 16),
                u16::from_str_radix(e_str, 16),
            )
        {
            return Ok(Tag(g, e));
        }
    }
    // Look up standard DICOM keyword.
    if let Some(entry) = StandardDataDictionary.by_name(s)
        && let TagRange::Single(tag) = entry.tag_range()
    {
        return Ok(tag);
    }
    Err(Error::Unsupported(format!(
        "unknown or invalid DICOM tag specifier: {spec:?}"
    )))
}

/// Validate a custom DICOM UID root prefix.
pub fn validate_uid_root(root: &str) -> Result<String> {
    let trimmed = root.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        return Err(Error::Unsupported("uid_root must not be empty".into()));
    }
    if trimmed.len() > 50 {
        return Err(Error::Unsupported(format!(
            "uid_root {trimmed:?} is too long (maximum 50 characters)"
        )));
    }
    for comp in trimmed.split('.') {
        if comp.is_empty() || !comp.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::Unsupported(format!(
                "invalid uid_root {trimmed:?}: components must be non-empty ASCII digits"
            )));
        }
        if comp.len() > 1 && comp.starts_with('0') {
            return Err(Error::Unsupported(format!(
                "invalid uid_root {trimmed:?}: component {comp:?} must not have leading zeros"
            )));
        }
    }
    Ok(trimmed.to_owned())
}

// ---- internal anonymization & modification logic -----------------------------

struct AnonContext<'a> {
    opts: &'a AnonymizeOptions,
    keep_set: &'a BTreeSet<Tag>,
    remove_set: &'a BTreeSet<Tag>,
    uid_root: Option<&'a str>,
    date_shift_days: i32,
}

fn anonymize_object(obj: &mut InMemDicomObject, ctx: &AnonContext<'_>, uids: &mut UidMap) {
    let all_tags: Vec<Tag> = obj.tags().collect();
    for tag in all_tags {
        // Explicit remove_tags always removes (unless also in keep_tags? No,
        // remove_tags is an explicit caller override).
        if ctx.remove_set.contains(&tag) {
            obj.remove_element(tag);
            continue;
        }

        // Private elements (odd group numbers).
        if is_private_tag(tag) {
            if ctx.keep_set.contains(&tag) {
                continue;
            }
            if ctx.opts.retain_safe_private {
                let is_pn = obj
                    .element_opt(tag)
                    .ok()
                    .flatten()
                    .is_some_and(|e| e.vr() == VR::PN);
                if is_pn {
                    obj.remove_element(tag);
                }
            } else {
                obj.remove_element(tag);
            }
            continue;
        }

        // Caller explicitly asked to keep this tag untouched.
        if ctx.keep_set.contains(&tag) {
            recurse_sequence(obj, tag, |item| anonymize_object(item, ctx, uids));
            continue;
        }

        // Structural and referenced UIDs -> deterministic job remapping.
        if is_remapped_uid_tag(tag) {
            if let Some(orig) = element_str(obj, tag) {
                let mapped = uids.map_uid_with_root(&orig, ctx.uid_root);
                obj.put(DataElement::new(tag, VR::UI, PrimitiveValue::from(mapped)));
            }
            continue;
        }

        // Device identity tags: remove unless `retain_device_identity`.
        if is_device_identity_tag(tag) {
            if !ctx.opts.retain_device_identity {
                obj.remove_element(tag);
            }
            continue;
        }

        // Type 2 PHI tags (PS3.15 Z): clear to zero-length.
        if is_zero_phi_tag(tag) {
            let vr = existing_or_dict_vr(obj, tag);
            obj.put(DataElement::empty(tag, vr));
            continue;
        }

        // Type 2 date/time tags (StudyDate, StudyTime).
        if is_zero_date_tag(tag) {
            if ctx.opts.retain_longitudinal_modified_dates {
                shift_date_element(obj, tag, ctx.date_shift_days, true);
            } else {
                let vr = existing_or_dict_vr(obj, tag);
                obj.put(DataElement::empty(tag, vr));
            }
            continue;
        }
        if is_zero_time_tag(tag) {
            if !ctx.opts.retain_longitudinal_modified_dates {
                let vr = existing_or_dict_vr(obj, tag);
                obj.put(DataElement::empty(tag, vr));
            }
            continue;
        }

        // Removable date/datetime/time tags.
        if is_removable_date_tag(tag) {
            if ctx.opts.retain_longitudinal_modified_dates {
                shift_date_element(obj, tag, ctx.date_shift_days, false);
            } else {
                obj.remove_element(tag);
            }
            continue;
        }
        if is_removable_time_tag(tag) {
            if !ctx.opts.retain_longitudinal_modified_dates {
                obj.remove_element(tag);
            }
            continue;
        }

        // Removable PHI tags (PS3.15 X).
        if is_remove_phi_tag(tag) {
            obj.remove_element(tag);
            continue;
        }

        // Recurse into any retained sequences (e.g. ReferencedImageSequence,
        // ReferencedSeriesSequence, SharedFunctionalGroupsSequence, etc.).
        recurse_sequence(obj, tag, |item| anonymize_object(item, ctx, uids));
    }
}

fn modify_object(obj: &mut InMemDicomObject, remove_set: &BTreeSet<Tag>, uids: &mut UidMap) {
    let all_tags: Vec<Tag> = obj.tags().collect();
    for tag in all_tags {
        if remove_set.contains(&tag) {
            obj.remove_element(tag);
            continue;
        }
        if is_remapped_uid_tag(tag) {
            if let Some(orig) = element_str(obj, tag) {
                let mapped = uids.map_uid(&orig);
                obj.put(DataElement::new(tag, VR::UI, PrimitiveValue::from(mapped)));
            }
            continue;
        }
        recurse_sequence(obj, tag, |item| modify_object(item, remove_set, uids));
    }
}

fn recurse_sequence<F>(obj: &mut InMemDicomObject, tag: Tag, mut f: F)
where
    F: FnMut(&mut InMemDicomObject),
{
    let is_seq = obj
        .element_opt(tag)
        .ok()
        .flatten()
        .is_some_and(|e| matches!(e.value(), DicomValue::Sequence(_)));
    if is_seq {
        obj.update_value(tag, |val| {
            if let DicomValue::Sequence(seq) = val {
                for item in seq.items_mut() {
                    f(item);
                }
            }
        });
    }
}

fn apply_replacements(
    obj: &mut InMemDicomObject,
    replace_map: &BTreeMap<Tag, String>,
) -> Result<()> {
    for (&tag, value) in replace_map {
        let vr = existing_or_dict_vr(obj, tag);
        let elem = build_element_from_str(tag, vr, value)?;
        obj.put(elem);
    }
    Ok(())
}

fn build_element_from_str(tag: Tag, vr: VR, value: &str) -> Result<DataElement<InMemDicomObject>> {
    if value.is_empty() {
        return Ok(DataElement::empty(tag, vr));
    }
    let prim = match vr {
        VR::US => {
            let n: u16 = value.trim().parse().map_err(|e| {
                Error::Unsupported(format!("invalid US integer for {tag}: {value:?} ({e})"))
            })?;
            PrimitiveValue::from(n)
        }
        VR::SS => {
            let n: i16 = value.trim().parse().map_err(|e| {
                Error::Unsupported(format!("invalid SS integer for {tag}: {value:?} ({e})"))
            })?;
            PrimitiveValue::from(n)
        }
        VR::UL => {
            let n: u32 = value.trim().parse().map_err(|e| {
                Error::Unsupported(format!("invalid UL integer for {tag}: {value:?} ({e})"))
            })?;
            PrimitiveValue::from(n)
        }
        VR::SL => {
            let n: i32 = value.trim().parse().map_err(|e| {
                Error::Unsupported(format!("invalid SL integer for {tag}: {value:?} ({e})"))
            })?;
            PrimitiveValue::from(n)
        }
        VR::FL => {
            let n: f32 = value.trim().parse().map_err(|e| {
                Error::Unsupported(format!("invalid FL float for {tag}: {value:?} ({e})"))
            })?;
            PrimitiveValue::from(n)
        }
        VR::FD => {
            let n: f64 = value.trim().parse().map_err(|e| {
                Error::Unsupported(format!("invalid FD float for {tag}: {value:?} ({e})"))
            })?;
            PrimitiveValue::from(n)
        }
        _ => PrimitiveValue::from(value),
    };
    Ok(DataElement::new(tag, vr, prim))
}

fn serialize_part10(obj: InMemDicomObject, meta_builder: FileMetaTableBuilder) -> Result<Vec<u8>> {
    let file_obj = obj.with_meta(meta_builder).map_err(|e| Error::Dicom {
        path: PathBuf::from("<memory>"),
        message: format!("building file meta table: {e}"),
    })?;
    let mut out = Vec::new();
    file_obj.write_all(&mut out).map_err(|e| Error::Dicom {
        path: PathBuf::from("<memory>"),
        message: format!("serializing DICOM Part-10: {e}"),
    })?;
    Ok(out)
}

fn deidentification_method_string(opts: &AnonymizeOptions) -> String {
    let mut flags: Vec<&str> = Vec::new();
    if opts.retain_longitudinal_modified_dates {
        flags.push("ModDates");
    }
    if opts.retain_safe_private {
        flags.push("SafePriv");
    }
    if opts.retain_device_identity {
        flags.push("DeviceId");
    }
    if flags.is_empty() {
        "DICOM PS3.15 Basic Profile".to_owned()
    } else {
        format!("DICOM PS3.15 Basic (+{})", flags.join(","))
    }
}

fn parse_tag_set(specs: &[String]) -> Result<BTreeSet<Tag>> {
    let mut out = BTreeSet::new();
    for spec in specs {
        out.insert(parse_tag_spec(spec)?);
    }
    Ok(out)
}

fn parse_replace_map(raw: &BTreeMap<String, String>) -> Result<BTreeMap<Tag, String>> {
    let mut out = BTreeMap::new();
    for (spec, val) in raw {
        out.insert(parse_tag_spec(spec)?, val.clone());
    }
    Ok(out)
}

fn existing_or_dict_vr(obj: &InMemDicomObject, tag: Tag) -> VR {
    if let Ok(Some(elem)) = obj.element_opt(tag) {
        let vr = elem.vr();
        if vr != VR::UN {
            return vr;
        }
    }
    StandardDataDictionary
        .by_tag(tag)
        .map(|entry| entry.vr().relaxed())
        .unwrap_or(VR::LO)
}

fn element_str(obj: &InMemDicomObject, tag: Tag) -> Option<String> {
    obj.element_opt(tag)
        .ok()
        .flatten()
        .and_then(|e| e.to_str().ok())
        .map(|s| trim_dicom_uid(&s).to_owned())
        .filter(|s| !s.is_empty())
}

fn trim_dicom_uid(s: &str) -> &str {
    s.trim_matches(|c: char| c == '\0' || c.is_whitespace())
}

// ---- PS3.15 tag classification ----------------------------------------------

fn is_private_tag(tag: Tag) -> bool {
    tag.group() % 2 == 1
}

/// Structural and cross-reference UIDs remapped deterministically per job.
#[allow(deprecated)]
fn is_remapped_uid_tag(tag: Tag) -> bool {
    matches!(
        tag,
        tags::STUDY_INSTANCE_UID
            | tags::SERIES_INSTANCE_UID
            | tags::SOP_INSTANCE_UID
            | tags::FRAME_OF_REFERENCE_UID
            | tags::SYNCHRONIZATION_FRAME_OF_REFERENCE_UID
            | tags::REFERENCED_SOP_INSTANCE_UID
            | tags::REFERENCED_SOP_INSTANCE_UID_IN_FILE
            | tags::REFERENCED_FRAME_OF_REFERENCE_UID
            | tags::RELATED_FRAME_OF_REFERENCE_UID
            | tags::CONCATENATION_UID
            | tags::DIMENSION_ORGANIZATION_UID
            | tags::IRRADIATION_EVENT_UID
            | tags::INSTANCE_CREATOR_UID
            | tags::TRANSACTION_UID
            | tags::FIDUCIAL_UID
            | tags::STORAGE_MEDIA_FILE_SET_UID
            | tags::UID
            | tags::OBSERVATION_UID
            | tags::TRACKING_UID
    )
}

/// PS3.15 Type 2 PHI tags cleared to zero-length (`Z`).
fn is_zero_phi_tag(tag: Tag) -> bool {
    matches!(
        tag,
        tags::PATIENT_NAME
            | tags::PATIENT_ID
            | tags::PATIENT_BIRTH_DATE
            | tags::PATIENT_SEX
            | tags::ACCESSION_NUMBER
            | tags::REFERRING_PHYSICIAN_NAME
            | tags::STUDY_ID
            | tags::CONTENT_CREATOR_NAME
    )
}

/// PS3.15 Type 2 date tags (`StudyDate`).
fn is_zero_date_tag(tag: Tag) -> bool {
    tag == tags::STUDY_DATE
}

/// PS3.15 Type 2 time tags (`StudyTime`).
fn is_zero_time_tag(tag: Tag) -> bool {
    tag == tags::STUDY_TIME
}

/// Non-Type-2 date / datetime tags shifted under `retain_longitudinal_modified_dates`
/// or removed otherwise.
#[allow(deprecated)]
fn is_removable_date_tag(tag: Tag) -> bool {
    matches!(
        tag,
        tags::SERIES_DATE
            | tags::ACQUISITION_DATE
            | tags::CONTENT_DATE
            | tags::OVERLAY_DATE
            | tags::CURVE_DATE
            | tags::INSTANCE_CREATION_DATE
            | tags::ACQUISITION_DATE_TIME
            | tags::DATE_OF_SECONDARY_CAPTURE
            | tags::PERFORMED_PROCEDURE_STEP_START_DATE
            | tags::PERFORMED_PROCEDURE_STEP_END_DATE
            | tags::SCHEDULED_PROCEDURE_STEP_START_DATE
            | tags::SCHEDULED_PROCEDURE_STEP_END_DATE
    )
}

/// Non-Type-2 time tags retained under `retain_longitudinal_modified_dates`
/// or removed otherwise.
#[allow(deprecated)]
fn is_removable_time_tag(tag: Tag) -> bool {
    matches!(
        tag,
        tags::SERIES_TIME
            | tags::ACQUISITION_TIME
            | tags::CONTENT_TIME
            | tags::OVERLAY_TIME
            | tags::CURVE_TIME
            | tags::INSTANCE_CREATION_TIME
            | tags::TIME_OF_SECONDARY_CAPTURE
            | tags::PERFORMED_PROCEDURE_STEP_START_TIME
            | tags::PERFORMED_PROCEDURE_STEP_END_TIME
            | tags::SCHEDULED_PROCEDURE_STEP_START_TIME
            | tags::SCHEDULED_PROCEDURE_STEP_END_TIME
    )
}

/// PS3.15 Device Identity tags (removed unless `retain_device_identity`).
fn is_device_identity_tag(tag: Tag) -> bool {
    matches!(
        tag,
        tags::STATION_NAME
            | tags::DEVICE_SERIAL_NUMBER
            | tags::DEVICE_UID
            | tags::MANUFACTURER
            | tags::MANUFACTURER_MODEL_NAME
            | tags::SOFTWARE_VERSIONS
            | tags::DETECTOR_ID
            | tags::PLATE_ID
            | tags::GENERATOR_ID
            | tags::CASSETTE_ID
            | tags::GANTRY_ID
            | tags::UNIQUE_DEVICE_IDENTIFIER
    )
}

/// PS3.15 Basic Profile removable (`X`) PHI attributes.
#[allow(deprecated)]
fn is_remove_phi_tag(tag: Tag) -> bool {
    matches!(
        tag,
        tags::INSTITUTION_NAME
            | tags::INSTITUTION_ADDRESS
            | tags::INSTITUTIONAL_DEPARTMENT_NAME
            | tags::REFERRING_PHYSICIAN_ADDRESS
            | tags::REFERRING_PHYSICIAN_TELEPHONE_NUMBERS
            | tags::PHYSICIANS_OF_RECORD
            | tags::PERFORMING_PHYSICIAN_NAME
            | tags::NAME_OF_PHYSICIANS_READING_STUDY
            | tags::OPERATORS_NAME
            | tags::ADMITTING_DIAGNOSES_DESCRIPTION
            | tags::STUDY_DESCRIPTION
            | tags::SERIES_DESCRIPTION
            | tags::ISSUER_OF_PATIENT_ID
            | tags::PATIENT_BIRTH_TIME
            | tags::OTHER_PATIENT_I_DS
            | tags::OTHER_PATIENT_I_DS_SEQUENCE
            | tags::OTHER_PATIENT_NAMES
            | tags::PATIENT_BIRTH_NAME
            | tags::PATIENT_AGE
            | tags::PATIENT_SIZE
            | tags::PATIENT_WEIGHT
            | tags::PATIENT_ADDRESS
            | tags::PATIENT_MOTHER_BIRTH_NAME
            | tags::MILITARY_RANK
            | tags::BRANCH_OF_SERVICE
            | tags::MEDICAL_RECORD_LOCATOR
            | tags::MEDICAL_ALERTS
            | tags::ALLERGIES
            | tags::COUNTRY_OF_RESIDENCE
            | tags::REGION_OF_RESIDENCE
            | tags::PATIENT_TELEPHONE_NUMBERS
            | tags::ETHNIC_GROUP
            | tags::OCCUPATION
            | tags::ADDITIONAL_PATIENT_HISTORY
            | tags::PATIENT_COMMENTS
            | tags::STUDY_COMMENTS
            | tags::REQUESTING_PHYSICIAN
            | tags::REQUESTING_SERVICE
            | tags::REQUESTED_PROCEDURE_DESCRIPTION
            | tags::SCHEDULED_STATION_AE_TITLE
            | tags::SCHEDULED_PERFORMING_PHYSICIAN_NAME
            | tags::PERFORMED_STATION_AE_TITLE
            | tags::PERFORMED_STATION_NAME
            | tags::PERFORMED_LOCATION
            | tags::CURRENT_PATIENT_LOCATION
            | tags::PATIENT_INSTITUTION_RESIDENCE
            | tags::PERSON_NAME
            | tags::IMAGE_COMMENTS
            | tags::DERIVATION_DESCRIPTION
            | tags::PROTOCOL_NAME
            | tags::CONTRIBUTION_DESCRIPTION
            | tags::VERIFYING_OBSERVER_NAME
            | tags::VERIFYING_ORGANIZATION
    )
}

// ---- date shifting helpers (Gregorian civil calendar) -----------------------

fn shift_date_element(obj: &mut InMemDicomObject, tag: Tag, shift_days: i32, keep_empty: bool) {
    let vr = existing_or_dict_vr(obj, tag);
    let Some(raw) = element_str(obj, tag) else {
        if !keep_empty {
            obj.remove_element(tag);
        }
        return;
    };
    let shifted = if vr == VR::DT {
        shift_dicom_datetime(&raw, shift_days)
    } else {
        shift_dicom_date(&raw, shift_days)
    };
    match shifted {
        Some(v) => {
            obj.put(DataElement::new(tag, vr, PrimitiveValue::from(v)));
        }
        None if keep_empty => {
            obj.put(DataElement::empty(tag, vr));
        }
        None => {
            obj.remove_element(tag);
        }
    }
}

/// Shift a DICOM `DA` string (`YYYYMMDD`) by `shift_days` days.
fn shift_dicom_date(da: &str, shift_days: i32) -> Option<String> {
    if da.len() != 8 || !da.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let y: i32 = da[0..4].parse().ok()?;
    let m: u32 = da[4..6].parse().ok()?;
    let d: u32 = da[6..8].parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let days = days_from_civil(y, m, d) + i64::from(shift_days);
    let (ny, nm, nd) = civil_from_days(days);
    if !(1900..=9999).contains(&ny) {
        return None;
    }
    Some(format!("{ny:04}{nm:02}{nd:02}"))
}

/// Shift a DICOM `DT` string (`YYYYMMDD...`) by `shift_days` days, preserving
/// any trailing time and timezone suffix.
fn shift_dicom_datetime(dt: &str, shift_days: i32) -> Option<String> {
    if dt.len() < 8 {
        return None;
    }
    let shifted_prefix = shift_dicom_date(&dt[..8], shift_days)?;
    Some(format!("{shifted_prefix}{}", &dt[8..]))
}

/// Howard Hinnant's proleptic Gregorian `days_from_civil` (days since 1970-01-01).
fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    let y = i64::from(y) - if m <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = u64::from(m);
    let d = u64::from(d);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// Inverse of [`days_from_civil`].
fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + if m <= 2 { 1 } else { 0 };
    (y as i32, m as u32, d as u32)
}

// ---- deterministic 128-bit UID derivation (zero external crates) ------------

fn fresh_seed() -> u128 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = SEED_COUNTER.fetch_add(1, Ordering::Relaxed);
    let r1 = hash_random_state(seq, nanos as u64);
    let r2 = hash_random_state(
        seq.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        (nanos >> 64) as u64,
    );
    ((r1 as u128) << 64) | (r2 as u128)
}

fn hash_random_state(a: u64, b: u64) -> u64 {
    let state = RandomState::new();
    let mut h = state.build_hasher();
    h.write_u64(a);
    h.write_u64(b);
    h.finish()
}

/// Deterministic 128-bit keyed mix of `(seed, input, attempt)` using
/// SplitMix64 + FNV-1a-style absorption so identical `(seed, input)` pairs
/// always produce the exact same 128-bit integer across platforms and runs.
fn derive_u128(seed: u128, input: &str, attempt: u64) -> u128 {
    let hi = splitmix64_absorb(
        (seed >> 64) as u64 ^ 0xA076_1D64_78BD_642F,
        input.as_bytes(),
        attempt,
    );
    let lo = splitmix64_absorb(
        (seed as u64) ^ 0xE703_7ED1_A0B4_28DB,
        input.as_bytes(),
        attempt.wrapping_add(1),
    );
    ((hi as u128) << 64) | (lo as u128)
}

fn splitmix64_absorb(mut state: u64, bytes: &[u8], domain: u64) -> u64 {
    state = splitmix64(state ^ domain);
    for &b in bytes {
        state = splitmix64(state ^ u64::from(b));
    }
    state = splitmix64(state ^ (bytes.len() as u64));
    splitmix64(state)
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn format_decimal_bounded(val: u128, max_digits: usize) -> String {
    if max_digits >= 39 {
        return val.to_string();
    }
    let s = val.to_string();
    if s.len() <= max_digits {
        return s;
    }
    // Trim to `max_digits` without creating a leading zero on a multi-digit
    // component.
    let slice = &s[..max_digits];
    let trimmed = slice.trim_start_matches('0');
    if trimmed.is_empty() {
        "1".to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Ensure the standard DICOM UID table stays referenced even when only used in
/// tests; kept private.
#[allow(dead_code)]
const _DEFAULT_TS: &str = std_uids::EXPLICIT_VR_LITTLE_ENDIAN;

#[cfg(test)]
mod tests {
    use super::*;
    use dicom_core::value::DataSetSequence;

    #[allow(deprecated)]
    fn sample_dicom_bytes(
        study_uid: &str,
        series_uid: &str,
        sop_uid: &str,
        frame_of_ref_uid: &str,
        referenced_sop_uid: Option<&str>,
    ) -> Vec<u8> {
        let mut obj = InMemDicomObject::from_element_iter([
            DataElement::new(
                tags::SOP_CLASS_UID,
                VR::UI,
                PrimitiveValue::from(std_uids::CT_IMAGE_STORAGE),
            ),
            DataElement::new(
                tags::SOP_INSTANCE_UID,
                VR::UI,
                PrimitiveValue::from(sop_uid),
            ),
            DataElement::new(
                tags::STUDY_INSTANCE_UID,
                VR::UI,
                PrimitiveValue::from(study_uid),
            ),
            DataElement::new(
                tags::SERIES_INSTANCE_UID,
                VR::UI,
                PrimitiveValue::from(series_uid),
            ),
            DataElement::new(
                tags::FRAME_OF_REFERENCE_UID,
                VR::UI,
                PrimitiveValue::from(frame_of_ref_uid),
            ),
            DataElement::new(tags::MODALITY, VR::CS, PrimitiveValue::from("CT")),
            DataElement::new(tags::PATIENT_NAME, VR::PN, PrimitiveValue::from("DOE^JANE")),
            DataElement::new(tags::PATIENT_ID, VR::LO, PrimitiveValue::from("MRN-123456")),
            DataElement::new(
                tags::PATIENT_BIRTH_DATE,
                VR::DA,
                PrimitiveValue::from("19800515"),
            ),
            DataElement::new(tags::PATIENT_SEX, VR::CS, PrimitiveValue::from("F")),
            DataElement::new(
                tags::ACCESSION_NUMBER,
                VR::SH,
                PrimitiveValue::from("ACC-9999"),
            ),
            DataElement::new(
                tags::REFERRING_PHYSICIAN_NAME,
                VR::PN,
                PrimitiveValue::from("SMITH^JOHN"),
            ),
            DataElement::new(
                tags::INSTITUTION_NAME,
                VR::LO,
                PrimitiveValue::from("General Hospital"),
            ),
            DataElement::new(
                tags::OTHER_PATIENT_I_DS,
                VR::LO,
                PrimitiveValue::from("ALT-ID-77"),
            ),
            DataElement::new(tags::STUDY_ID, VR::SH, PrimitiveValue::from("ST-42")),
            DataElement::new(
                tags::OPERATORS_NAME,
                VR::PN,
                PrimitiveValue::from("TECH^ALICE"),
            ),
            DataElement::new(
                tags::PERFORMING_PHYSICIAN_NAME,
                VR::PN,
                PrimitiveValue::from("DOC^BOB"),
            ),
            DataElement::new(tags::STUDY_DATE, VR::DA, PrimitiveValue::from("20250310")),
            DataElement::new(tags::STUDY_TIME, VR::TM, PrimitiveValue::from("143022")),
            DataElement::new(tags::SERIES_DATE, VR::DA, PrimitiveValue::from("20250310")),
            DataElement::new(
                tags::STATION_NAME,
                VR::SH,
                PrimitiveValue::from("CT_SCANNER_01"),
            ),
            DataElement::new(
                tags::DEVICE_SERIAL_NUMBER,
                VR::LO,
                PrimitiveValue::from("SN-888777"),
            ),
            DataElement::new(
                tags::MANUFACTURER,
                VR::LO,
                PrimitiveValue::from("ACME Medical"),
            ),
            // Private creator + safe private tag + PN private tag.
            DataElement::new(
                Tag(0x0009, 0x0010),
                VR::LO,
                PrimitiveValue::from("ACME_PRIVATE"),
            ),
            DataElement::new(
                Tag(0x0009, 0x1001),
                VR::LO,
                PrimitiveValue::from("SAFE_CALIBRATION_VALUE"),
            ),
            DataElement::new(
                Tag(0x0009, 0x1002),
                VR::PN,
                PrimitiveValue::from("PRIVATE^PERSON"),
            ),
            // Image pixel attributes so the object is a valid CT image.
            DataElement::new(tags::SAMPLES_PER_PIXEL, VR::US, PrimitiveValue::from(1u16)),
            DataElement::new(
                tags::PHOTOMETRIC_INTERPRETATION,
                VR::CS,
                PrimitiveValue::from("MONOCHROME2"),
            ),
            DataElement::new(tags::ROWS, VR::US, PrimitiveValue::from(4u16)),
            DataElement::new(tags::COLUMNS, VR::US, PrimitiveValue::from(4u16)),
            DataElement::new(tags::BITS_ALLOCATED, VR::US, PrimitiveValue::from(16u16)),
            DataElement::new(tags::BITS_STORED, VR::US, PrimitiveValue::from(12u16)),
            DataElement::new(tags::HIGH_BIT, VR::US, PrimitiveValue::from(11u16)),
            DataElement::new(
                tags::PIXEL_REPRESENTATION,
                VR::US,
                PrimitiveValue::from(0u16),
            ),
            DataElement::new(
                tags::PIXEL_DATA,
                VR::OW,
                PrimitiveValue::from(vec![0u8; 4 * 4 * 2]),
            ),
        ]);

        if let Some(ref_sop) = referenced_sop_uid {
            let item = InMemDicomObject::from_element_iter([
                DataElement::new(
                    tags::REFERENCED_SOP_CLASS_UID,
                    VR::UI,
                    PrimitiveValue::from(std_uids::CT_IMAGE_STORAGE),
                ),
                DataElement::new(
                    tags::REFERENCED_SOP_INSTANCE_UID,
                    VR::UI,
                    PrimitiveValue::from(ref_sop),
                ),
                DataElement::new(
                    tags::INSTITUTION_NAME,
                    VR::LO,
                    PrimitiveValue::from("Nested PHI Hospital"),
                ),
            ]);
            obj.put(DataElement::new(
                tags::REFERENCED_IMAGE_SEQUENCE,
                VR::SQ,
                DataSetSequence::from(vec![item]),
            ));
        }

        let file = obj
            .with_meta(
                FileMetaTableBuilder::new()
                    .transfer_syntax(std_uids::EXPLICIT_VR_LITTLE_ENDIAN)
                    .media_storage_sop_class_uid(std_uids::CT_IMAGE_STORAGE)
                    .media_storage_sop_instance_uid(sop_uid)
                    .source_application_entity_title("HOSPITAL_PACS"),
            )
            .unwrap();
        let mut buf = Vec::new();
        file.write_all(&mut buf).unwrap();
        buf
    }

    fn read_str(obj: &InMemDicomObject, tag: Tag) -> Option<String> {
        obj.element_opt(tag)
            .ok()
            .flatten()
            .and_then(|e| e.to_str().ok())
            .map(|s| {
                s.trim_matches(|c: char| c == '\0' || c.is_whitespace())
                    .to_owned()
            })
    }

    #[test]
    #[allow(deprecated)]
    fn basic_profile_strips_phi_and_sets_audit_tags() {
        let raw = sample_dicom_bytes(
            "1.2.3.100",
            "1.2.3.100.1",
            "1.2.3.100.1.1",
            "1.2.3.100.99",
            None,
        );
        let opts = AnonymizeOptions::default();
        let mut uids = UidMap::with_seed(42);
        let out = anonymize_dicom_bytes(&raw, &opts, &mut uids).unwrap();

        let parsed = dicom_object::from_reader(Cursor::new(&out)).unwrap();

        // Type 2 PHI tags cleared to zero-length.
        for tag in [
            tags::PATIENT_NAME,
            tags::PATIENT_ID,
            tags::PATIENT_BIRTH_DATE,
            tags::PATIENT_SEX,
            tags::ACCESSION_NUMBER,
            tags::REFERRING_PHYSICIAN_NAME,
            tags::STUDY_ID,
            tags::STUDY_DATE,
            tags::STUDY_TIME,
        ] {
            let val = read_str(&parsed, tag).unwrap();
            assert!(val.is_empty(), "expected {tag} to be cleared, got {val:?}");
        }

        // Removable PHI, device identity, and private tags stripped.
        for tag in [
            tags::INSTITUTION_NAME,
            tags::OTHER_PATIENT_I_DS,
            tags::OPERATORS_NAME,
            tags::PERFORMING_PHYSICIAN_NAME,
            tags::SERIES_DATE,
            tags::STATION_NAME,
            tags::DEVICE_SERIAL_NUMBER,
            tags::MANUFACTURER,
            Tag(0x0009, 0x0010),
            Tag(0x0009, 0x1001),
            Tag(0x0009, 0x1002),
        ] {
            assert!(
                parsed.element_opt(tag).unwrap().is_none(),
                "expected {tag} to be removed"
            );
        }

        // Source AE stripped from file meta.
        assert!(parsed.meta().source_application_entity_title.is_none());

        // De-identification indicator tags set.
        assert_eq!(
            read_str(&parsed, tags::PATIENT_IDENTITY_REMOVED).as_deref(),
            Some("YES")
        );
        let method = read_str(&parsed, tags::DEIDENTIFICATION_METHOD).unwrap();
        assert!(method.contains("PS3.15"), "method={method:?}");
        assert!(method.len() <= 64);

        // Pixel geometry and modality preserved.
        assert_eq!(read_str(&parsed, tags::MODALITY).as_deref(), Some("CT"));
        assert_eq!(
            parsed.element(tags::ROWS).unwrap().to_int::<u16>().unwrap(),
            4
        );

        // UIDs remapped to valid 2.25.<u128> UIDs and file meta matches SOPInstanceUID.
        let new_study = read_str(&parsed, tags::STUDY_INSTANCE_UID).unwrap();
        let new_series = read_str(&parsed, tags::SERIES_INSTANCE_UID).unwrap();
        let new_sop = read_str(&parsed, tags::SOP_INSTANCE_UID).unwrap();
        let new_for = read_str(&parsed, tags::FRAME_OF_REFERENCE_UID).unwrap();
        for uid in [&new_study, &new_series, &new_sop, &new_for] {
            assert!(uid.starts_with("2.25."), "uid={uid}");
            assert!(uid.len() <= 64, "uid too long: {uid}");
        }
        assert_ne!(new_study, "1.2.3.100");
        assert_eq!(
            trim_dicom_uid(&parsed.meta().media_storage_sop_instance_uid),
            new_sop
        );
    }

    #[test]
    fn uid_map_preserves_study_series_and_nested_references() {
        let s1 = sample_dicom_bytes(
            "1.2.840.1",
            "1.2.840.1.10",
            "1.2.840.1.10.1",
            "1.2.840.1.99",
            None,
        );
        let s2 = sample_dicom_bytes(
            "1.2.840.1",
            "1.2.840.1.10",
            "1.2.840.1.10.2",
            "1.2.840.1.99",
            Some("1.2.840.1.10.1"),
        );

        let opts = AnonymizeOptions::default();
        let mut uids = UidMap::with_seed(999);
        let out1 = anonymize_dicom_bytes(&s1, &opts, &mut uids).unwrap();
        let out2 = anonymize_dicom_bytes(&s2, &opts, &mut uids).unwrap();

        let p1 = dicom_object::from_reader(Cursor::new(&out1)).unwrap();
        let p2 = dicom_object::from_reader(Cursor::new(&out2)).unwrap();

        // Same study, same series, same FrameOfReferenceUID, distinct SOPInstanceUID.
        assert_eq!(
            read_str(&p1, tags::STUDY_INSTANCE_UID),
            read_str(&p2, tags::STUDY_INSTANCE_UID)
        );
        assert_eq!(
            read_str(&p1, tags::SERIES_INSTANCE_UID),
            read_str(&p2, tags::SERIES_INSTANCE_UID)
        );
        assert_eq!(
            read_str(&p1, tags::FRAME_OF_REFERENCE_UID),
            read_str(&p2, tags::FRAME_OF_REFERENCE_UID)
        );
        assert_ne!(
            read_str(&p1, tags::SOP_INSTANCE_UID),
            read_str(&p2, tags::SOP_INSTANCE_UID)
        );

        // Nested ReferencedSOPInstanceUID in p2 matches p1's new SOPInstanceUID,
        // and nested InstitutionName PHI was stripped.
        let seq = p2
            .element(tags::REFERENCED_IMAGE_SEQUENCE)
            .unwrap()
            .items()
            .unwrap();
        assert_eq!(seq.len(), 1);
        assert_eq!(
            read_str(&seq[0], tags::REFERENCED_SOP_INSTANCE_UID),
            read_str(&p1, tags::SOP_INSTANCE_UID)
        );
        assert!(
            seq[0]
                .element_opt(tags::INSTITUTION_NAME)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn options_flags_and_overrides_work() {
        let raw = sample_dicom_bytes("1.2.3.1", "1.2.3.1.1", "1.2.3.1.1.1", "1.2.3.1.9", None);
        let mut replace = BTreeMap::new();
        replace.insert("PatientID".into(), "ANON-001".into());
        replace.insert("(0010,0010)".into(), "ANON^STUDY".into());

        let opts = AnonymizeOptions {
            retain_longitudinal_modified_dates: true,
            retain_safe_private: true,
            retain_device_identity: true,
            keep_tags: vec!["InstitutionName".into()],
            replace_tags: replace,
            remove_tags: vec!["Modality".into()],
            uid_root: Some("1.2.826.0.1.3680043.8.498".into()),
        };
        let mut uids = UidMap::with_seed(77);
        let out = anonymize_dicom_bytes(&raw, &opts, &mut uids).unwrap();
        let parsed = dicom_object::from_reader(Cursor::new(&out)).unwrap();

        // Dates shifted consistently (different from original 20250310, same shift across tags).
        let study_date = read_str(&parsed, tags::STUDY_DATE).unwrap();
        let series_date = read_str(&parsed, tags::SERIES_DATE).unwrap();
        assert_eq!(study_date.len(), 8);
        assert_ne!(study_date, "20250310");
        assert_eq!(study_date, series_date);
        assert_eq!(
            read_str(&parsed, tags::STUDY_TIME).as_deref(),
            Some("143022")
        );
        // PatientBirthDate is still cleared even with longitudinal dates enabled.
        assert_eq!(
            read_str(&parsed, tags::PATIENT_BIRTH_DATE).as_deref(),
            Some("")
        );

        // Safe private tag retained, private PN stripped.
        assert_eq!(
            read_str(&parsed, Tag(0x0009, 0x1001)).as_deref(),
            Some("SAFE_CALIBRATION_VALUE")
        );
        assert!(parsed.element_opt(Tag(0x0009, 0x1002)).unwrap().is_none());

        // Device identity retained.
        assert_eq!(
            read_str(&parsed, tags::STATION_NAME).as_deref(),
            Some("CT_SCANNER_01")
        );
        assert_eq!(
            read_str(&parsed, tags::MANUFACTURER).as_deref(),
            Some("ACME Medical")
        );

        // keep_tags, replace_tags, remove_tags honored.
        assert_eq!(
            read_str(&parsed, tags::INSTITUTION_NAME).as_deref(),
            Some("General Hospital")
        );
        assert_eq!(
            read_str(&parsed, tags::PATIENT_ID).as_deref(),
            Some("ANON-001")
        );
        assert_eq!(
            read_str(&parsed, tags::PATIENT_NAME).as_deref(),
            Some("ANON^STUDY")
        );
        assert!(parsed.element_opt(tags::MODALITY).unwrap().is_none());

        // Custom UID root applied and <= 64 chars.
        let new_study = read_str(&parsed, tags::STUDY_INSTANCE_UID).unwrap();
        assert!(new_study.starts_with("1.2.826.0.1.3680043.8.498."));
        assert!(new_study.len() <= 64);
    }

    #[test]
    fn modify_dicom_bytes_rewrites_selected_tags_with_fresh_uids() {
        let raw = sample_dicom_bytes("1.2.3.50", "1.2.3.50.1", "1.2.3.50.1.1", "1.2.3.50.9", None);
        let mut replace = BTreeMap::new();
        replace.insert("StudyDescription".into(), "Modified Study".into());
        replace.insert("PatientName".into(), "MODIFIED^PATIENT".into());
        let remove = vec!["InstitutionName".into(), "00080050".into()];

        let mut uids = UidMap::with_seed(123);
        let out = modify_dicom_bytes(&raw, &replace, &remove, &mut uids).unwrap();
        let parsed = dicom_object::from_reader(Cursor::new(&out)).unwrap();

        assert_eq!(
            read_str(&parsed, tags::STUDY_DESCRIPTION).as_deref(),
            Some("Modified Study")
        );
        assert_eq!(
            read_str(&parsed, tags::PATIENT_NAME).as_deref(),
            Some("MODIFIED^PATIENT")
        );
        // Untouched PHI stays intact in modify mode.
        assert_eq!(
            read_str(&parsed, tags::PATIENT_ID).as_deref(),
            Some("MRN-123456")
        );
        // Removed tags are absent.
        assert!(
            parsed
                .element_opt(tags::INSTITUTION_NAME)
                .unwrap()
                .is_none()
        );
        assert!(
            parsed
                .element_opt(tags::ACCESSION_NUMBER)
                .unwrap()
                .is_none()
        );
        // Fresh UIDs were generated.
        assert_ne!(
            read_str(&parsed, tags::STUDY_INSTANCE_UID).as_deref(),
            Some("1.2.3.50")
        );
        assert_ne!(
            read_str(&parsed, tags::SOP_INSTANCE_UID).as_deref(),
            Some("1.2.3.50.1.1")
        );
        assert_eq!(
            trim_dicom_uid(&parsed.meta().media_storage_sop_instance_uid),
            read_str(&parsed, tags::SOP_INSTANCE_UID).unwrap()
        );
    }

    #[test]
    fn parse_tag_spec_supports_keywords_and_hex() {
        assert_eq!(parse_tag_spec("PatientName").unwrap(), tags::PATIENT_NAME);
        assert_eq!(parse_tag_spec("00100010").unwrap(), tags::PATIENT_NAME);
        assert_eq!(parse_tag_spec("(0010,0010)").unwrap(), tags::PATIENT_NAME);
        assert_eq!(parse_tag_spec("0010,0010").unwrap(), tags::PATIENT_NAME);
        assert_eq!(parse_tag_spec("0010:0010").unwrap(), tags::PATIENT_NAME);
        assert!(parse_tag_spec("NotARealTag").is_err());
        assert!(parse_tag_spec("").is_err());
    }

    #[test]
    fn date_shift_handles_leap_years() {
        assert_eq!(
            shift_dicom_date("20240301", -1).as_deref(),
            Some("20240229")
        );
        assert_eq!(
            shift_dicom_date("20230301", -1).as_deref(),
            Some("20230228")
        );
        assert_eq!(
            shift_dicom_datetime("20240301123045.123+0000", -1).as_deref(),
            Some("20240229123045.123+0000")
        );
    }
}
