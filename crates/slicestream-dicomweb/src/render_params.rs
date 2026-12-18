//! PS3.18 rendered and thumbnail query parameter parsing.

use std::fmt;

use percent_encoding::percent_decode_str;

/// VOI LUT function for the PS3.18 `window` parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoiFunction {
    Linear,
    LinearExact,
}

/// Parsed `window=center,width[,function]` parameter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowParam {
    pub center: f64,
    pub width: f64,
    pub function: VoiFunction,
}

/// Parsed `viewport=vw,vh[,sx,sy,sw,sh]` parameter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ViewportParam {
    pub vw: u32,
    pub vh: u32,
    pub crop: Option<(f64, f64, f64, f64)>,
}

/// Parsed query parameters for PS3.18 `/rendered` and `/thumbnail` endpoints.
#[derive(Debug, Clone, PartialEq)]
pub struct RenderQuery {
    pub window: Option<WindowParam>,
    pub viewport: Option<ViewportParam>,
    pub quality: u8,
}

impl Default for RenderQuery {
    fn default() -> Self {
        Self {
            window: None,
            viewport: None,
            quality: 90,
        }
    }
}

/// Invalid render query parameter (maps to HTTP 400).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderParamError(pub String);

impl fmt::Display for RenderParamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid render parameter: {}", self.0)
    }
}

impl std::error::Error for RenderParamError {}

fn decode_component(s: &str) -> Result<String, RenderParamError> {
    let plus_as_space = s.replace('+', " ");
    percent_decode_str(&plus_as_space)
        .decode_utf8()
        .map(|c| c.into_owned())
        .map_err(|_| RenderParamError("invalid percent-encoding in query".into()))
}

fn parse_finite_f64(s: &str, name: &str) -> Result<f64, RenderParamError> {
    let val: f64 = s
        .parse()
        .map_err(|_| RenderParamError(format!("invalid float for {name}: {s}")))?;
    if !val.is_finite() {
        return Err(RenderParamError(format!(
            "non-finite float for {name}: {s}"
        )));
    }
    Ok(val)
}

fn parse_window(value: &str) -> Result<WindowParam, RenderParamError> {
    let parts: Vec<&str> = value.split(',').map(str::trim).collect();
    if parts.len() != 2 && parts.len() != 3 {
        return Err(RenderParamError(
            "window requires 2 or 3 comma-separated values: center,width[,function]".into(),
        ));
    }
    let center = parse_finite_f64(parts[0], "window center")?;
    let width = parse_finite_f64(parts[1], "window width")?;
    if width <= 0.0 {
        return Err(RenderParamError("window width must be > 0".into()));
    }
    let function = if parts.len() == 2 {
        VoiFunction::Linear
    } else {
        match parts[2] {
            "LINEAR" => VoiFunction::Linear,
            "LINEAR_EXACT" => VoiFunction::LinearExact,
            other => {
                return Err(RenderParamError(format!(
                    "unsupported window function: {other}"
                )));
            }
        }
    };
    Ok(WindowParam {
        center,
        width,
        function,
    })
}

fn parse_viewport_dim(s: &str, name: &str) -> Result<u32, RenderParamError> {
    let dim: u32 = s
        .parse()
        .map_err(|_| RenderParamError(format!("invalid integer for {name}: {s}")))?;
    if !(1..=8192).contains(&dim) {
        return Err(RenderParamError(format!(
            "{name} must be within 1..=8192, got {dim}"
        )));
    }
    Ok(dim)
}

fn parse_viewport(value: &str) -> Result<ViewportParam, RenderParamError> {
    let parts: Vec<&str> = value.split(',').map(str::trim).collect();
    if parts.len() != 2 && parts.len() != 6 {
        return Err(RenderParamError(
            "viewport requires 2 or 6 comma-separated values: vw,vh[,sx,sy,sw,sh]".into(),
        ));
    }
    let vw = parse_viewport_dim(parts[0], "viewport vw")?;
    let vh = parse_viewport_dim(parts[1], "viewport vh")?;

    let crop = if parts.len() == 2 || parts[2..6].iter().all(|p| p.is_empty()) {
        None
    } else {
        let sx = if parts[2].is_empty() {
            0.0
        } else {
            parse_finite_f64(parts[2], "viewport sx")?
        };
        let sy = if parts[3].is_empty() {
            0.0
        } else {
            parse_finite_f64(parts[3], "viewport sy")?
        };
        if parts[4].is_empty() || parts[5].is_empty() {
            return Err(RenderParamError(
                "viewport crop sw and sh must be specified when crop is present".into(),
            ));
        }
        let sw = parse_finite_f64(parts[4], "viewport sw")?;
        let sh = parse_finite_f64(parts[5], "viewport sh")?;
        Some((sx, sy, sw, sh))
    };

    Ok(ViewportParam { vw, vh, crop })
}

fn parse_quality(value: &str) -> Result<u8, RenderParamError> {
    let q: u8 = value
        .trim()
        .parse()
        .map_err(|_| RenderParamError(format!("invalid quality integer: {value}")))?;
    if !(1..=100).contains(&q) {
        return Err(RenderParamError(format!(
            "quality must be within 1..=100, got {q}"
        )));
    }
    Ok(q)
}

/// Parses PS3.18 rendered/thumbnail query parameters from an optional raw query string.
///
/// Unknown query parameters are ignored cleanly per PS3.18 section 8.3.
pub fn parse_render_query(raw_query: Option<&str>) -> Result<RenderQuery, RenderParamError> {
    let mut out = RenderQuery::default();
    let Some(raw) = raw_query else {
        return Ok(out);
    };
    let raw = raw.strip_prefix('?').unwrap_or(raw);
    if raw.is_empty() {
        return Ok(out);
    }

    let mut seen_window = false;
    let mut seen_viewport = false;
    let mut seen_quality = false;

    for pair in raw.split('&').filter(|p| !p.is_empty()) {
        let (raw_name, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        let name = decode_component(raw_name)?;
        let value = decode_component(raw_value)?;

        match name.as_str() {
            "window" => {
                if std::mem::replace(&mut seen_window, true) {
                    return Err(RenderParamError("repeated window parameter".into()));
                }
                out.window = Some(parse_window(&value)?);
            }
            "viewport" => {
                if std::mem::replace(&mut seen_viewport, true) {
                    return Err(RenderParamError("repeated viewport parameter".into()));
                }
                out.viewport = Some(parse_viewport(&value)?);
            }
            "quality" => {
                if std::mem::replace(&mut seen_quality, true) {
                    return Err(RenderParamError("repeated quality parameter".into()));
                }
                out.quality = parse_quality(&value)?;
            }
            _ => {}
        }
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_when_none_or_empty() {
        let expected = RenderQuery {
            window: None,
            viewport: None,
            quality: 90,
        };
        assert_eq!(RenderQuery::default(), expected);
        assert_eq!(parse_render_query(None).unwrap(), expected);
        assert_eq!(parse_render_query(Some("")).unwrap(), expected);
        assert_eq!(parse_render_query(Some("?")).unwrap(), expected);
    }

    #[test]
    fn parses_window_variants() {
        let q = parse_render_query(Some("window=40,400")).unwrap();
        assert_eq!(
            q.window,
            Some(WindowParam {
                center: 40.0,
                width: 400.0,
                function: VoiFunction::Linear,
            })
        );

        let q = parse_render_query(Some("window=-600,1500,LINEAR")).unwrap();
        assert_eq!(
            q.window,
            Some(WindowParam {
                center: -600.0,
                width: 1500.0,
                function: VoiFunction::Linear,
            })
        );

        let q = parse_render_query(Some("window=50.5%2C350.25%2CLINEAR_EXACT")).unwrap();
        assert_eq!(
            q.window,
            Some(WindowParam {
                center: 50.5,
                width: 350.25,
                function: VoiFunction::LinearExact,
            })
        );

        let q = parse_render_query(Some("window=+40,+400")).unwrap();
        assert_eq!(
            q.window,
            Some(WindowParam {
                center: 40.0,
                width: 400.0,
                function: VoiFunction::Linear,
            })
        );
    }

    #[test]
    fn rejects_invalid_window() {
        for raw in [
            "window=",
            "window=40",
            "window=40,400,SIGMOID",
            "window=40,400,linear",
            "window=40,400,",
            "window=40,400,LINEAR,extra",
            "window=40,0",
            "window=40,-10",
            "window=NaN,400",
            "window=40,inf",
            "window=-inf,400",
            "window=abc,400",
        ] {
            assert!(parse_render_query(Some(raw)).is_err(), "{raw}");
        }
    }

    #[test]
    fn parses_viewport_variants() {
        let q = parse_render_query(Some("viewport=512,256")).unwrap();
        assert_eq!(
            q.viewport,
            Some(ViewportParam {
                vw: 512,
                vh: 256,
                crop: None,
            })
        );

        let q = parse_render_query(Some("viewport=1,8192")).unwrap();
        assert_eq!(
            q.viewport,
            Some(ViewportParam {
                vw: 1,
                vh: 8192,
                crop: None,
            })
        );

        let q = parse_render_query(Some("viewport=512%2C512%2C10%2C20.5%2C100%2C200")).unwrap();
        assert_eq!(
            q.viewport,
            Some(ViewportParam {
                vw: 512,
                vh: 512,
                crop: Some((10.0, 20.5, 100.0, 200.0)),
            })
        );

        // Empty crop fields (all 4 empty) -> None.
        let q = parse_render_query(Some("viewport=256,256,,,,")).unwrap();
        assert_eq!(
            q.viewport,
            Some(ViewportParam {
                vw: 256,
                vh: 256,
                crop: None,
            })
        );

        // Omitted sx/sy default to 0.0 when sw/sh are provided.
        let q = parse_render_query(Some("viewport=256,256,,,128,128")).unwrap();
        assert_eq!(
            q.viewport,
            Some(ViewportParam {
                vw: 256,
                vh: 256,
                crop: Some((0.0, 0.0, 128.0, 128.0)),
            })
        );
    }

    #[test]
    fn rejects_invalid_viewport() {
        for raw in [
            "viewport=",
            "viewport=512",
            "viewport=512,512,0",
            "viewport=512,512,0,0",
            "viewport=512,512,0,0,10",
            "viewport=512,512,0,0,10,10,1",
            "viewport=0,512",
            "viewport=512,0",
            "viewport=8193,512",
            "viewport=512,8193",
            "viewport=512.5,512",
            "viewport=-10,512",
            "viewport=512,512,NaN,0,10,10",
            "viewport=512,512,0,0,inf,10",
            "viewport=512,512,10,10,,",
        ] {
            assert!(parse_render_query(Some(raw)).is_err(), "{raw}");
        }
    }

    #[test]
    fn parses_and_validates_quality() {
        assert_eq!(parse_render_query(Some("quality=1")).unwrap().quality, 1);
        assert_eq!(
            parse_render_query(Some("quality=100")).unwrap().quality,
            100
        );
        assert_eq!(parse_render_query(Some("quality=75")).unwrap().quality, 75);

        for raw in [
            "quality=",
            "quality=0",
            "quality=101",
            "quality=256",
            "quality=-1",
            "quality=80.5",
            "quality=high",
        ] {
            assert!(parse_render_query(Some(raw)).is_err(), "{raw}");
        }
    }

    #[test]
    fn ignores_unknown_and_rejects_repeated_and_bad_percent() {
        let q = parse_render_query(Some(
            "accept=image/png&window=40,400&viewport=128,128&quality=85&foo=bar",
        ))
        .unwrap();
        assert_eq!(
            q,
            RenderQuery {
                window: Some(WindowParam {
                    center: 40.0,
                    width: 400.0,
                    function: VoiFunction::Linear,
                }),
                viewport: Some(ViewportParam {
                    vw: 128,
                    vh: 128,
                    crop: None,
                }),
                quality: 85,
            }
        );

        assert!(parse_render_query(Some("window=40,400&window=50,500")).is_err());
        assert!(parse_render_query(Some("viewport=10,10&viewport=20,20")).is_err());
        assert!(parse_render_query(Some("quality=80&quality=90")).is_err());
        assert!(parse_render_query(Some("quality=%FF")).is_err());
    }
}
