// Package slicestream provides a zero-dependency Go client for the slicestream
// DICOM server's HTTP REST and DICOMweb endpoints.
package slicestream

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const maxErrorBodyBytes = 1 << 20

// ClientError represents a non-2xx HTTP response returned by slicestream.
type ClientError struct {
	StatusCode int
	Body       string
}

func (e *ClientError) Error() string {
	if e.Body != "" {
		return fmt.Sprintf("slicestream: HTTP %d: %s", e.StatusCode, e.Body)
	}
	return fmt.Sprintf("slicestream: HTTP %d", e.StatusCode)
}

// FrameInfo contains pixel geometry, transfer syntax, and windowing metadata
// returned in the X-Slicestream-Frame-Info header and SeriesSummary.First.
type FrameInfo struct {
	Rows                      uint16   `json:"rows"`
	Columns                   uint16   `json:"columns"`
	BitsAllocated             uint16   `json:"bitsAllocated"`
	BitsStored                uint16   `json:"bitsStored"`
	SamplesPerPixel           uint16   `json:"samplesPerPixel"`
	PixelRepresentation       uint16   `json:"pixelRepresentation"`
	PhotometricInterpretation string   `json:"photometricInterpretation"`
	TransferSyntax            string   `json:"transferSyntax"`
	RescaleSlope              float64  `json:"rescaleSlope"`
	RescaleIntercept          float64  `json:"rescaleIntercept"`
	WindowCenter              *float64 `json:"windowCenter,omitempty"`
	WindowWidth               *float64 `json:"windowWidth,omitempty"`
}

// SeriesSummary describes an indexed DICOM series from /api/series.
type SeriesSummary struct {
	UID         string    `json:"uid"`
	Description *string   `json:"description,omitempty"`
	Modality    *string   `json:"modality,omitempty"`
	SliceCount  int       `json:"sliceCount"`
	First       FrameInfo `json:"first"`
}

// StudyStatusRow represents a study's stability status and aggregate counts
// returned by /api/studies and /api/studies/{uid}.
type StudyStatusRow struct {
	StudyUID         string  `json:"study_uid"`
	PatientID        string  `json:"patient_id"`
	PatientName      *string `json:"patient_name,omitempty"`
	StudyDate        *string `json:"study_date,omitempty"`
	StudyDescription *string `json:"study_description,omitempty"`
	SeriesCount      int64   `json:"series_count"`
	InstanceCount    int64   `json:"instance_count"`
	SizeBytes        int64   `json:"size_bytes"`
	Stable           bool    `json:"stable"`
	StableAt         *string `json:"stable_at,omitempty"`
	CreatedAt        string  `json:"created_at"`
	UpdatedAt        string  `json:"updated_at"`
}

// DICOMDataset represents a PS3.18 DICOM+JSON dataset object.
type DICOMDataset map[string]any

// FrameResponse holds a single slice's parsed frame info header and raw bytes.
type FrameResponse struct {
	Info *FrameInfo
	Data []byte
}

// BinaryResponse holds raw response bytes and the response Content-Type.
type BinaryResponse struct {
	ContentType string
	Data        []byte
}

// ListStudiesOptions configures query filters for ListStudies.
type ListStudiesOptions struct {
	Stable *bool
	Limit  int
	Offset int
}

// WindowParam specifies VOI windowing for /rendered and /thumbnail requests.
type WindowParam struct {
	Center   float64
	Width    float64
	Function string // Optional: "LINEAR" or "LINEAR_EXACT"
}

// ViewportCrop defines a source-space crop rectangle for viewport scaling.
type ViewportCrop struct {
	SX float64
	SY float64
	SW float64
	SH float64
}

// ViewportParam specifies target dimensions and optional source-space crop.
type ViewportParam struct {
	Width  int
	Height int
	Crop   *ViewportCrop
}

// RenderRequest configures a WADO-RS /rendered request.
type RenderRequest struct {
	StudyUID  string
	SeriesUID string
	SOPUID    string
	Frames    []int
	Format    string // "jpeg", "png", "image/jpeg", "image/png", or custom Accept value
	Window    *WindowParam
	Viewport  *ViewportParam
	Quality   int
}

// ThumbnailRequest configures a WADO-RS /thumbnail request.
type ThumbnailRequest struct {
	StudyUID  string
	SeriesUID string
	SOPUID    string
	Frame     int // Optional 1-based frame number
	Format    string
	Window    *WindowParam
	Viewport  *ViewportParam
	Quality   int
}

// Option configures a Client.
type Option func(*Client)

// WithBearerToken configures the Bearer token sent on STOW-RS and instance
// ingest requests.
func WithBearerToken(token string) Option {
	return func(c *Client) {
		c.token = token
	}
}

// WithHTTPClient overrides the underlying *http.Client.
func WithHTTPClient(httpClient *http.Client) Option {
	return func(c *Client) {
		if httpClient != nil {
			c.httpClient = httpClient
		}
	}
}

// Client communicates with a slicestream server over HTTP.
type Client struct {
	baseURL    string
	token      string
	httpClient *http.Client
}

// NewClient constructs a Client for the given base URL.
func NewClient(baseURL string, opts ...Option) *Client {
	c := &Client{
		baseURL:    strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{Timeout: 60 * time.Second},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *Client) buildURL(path string, query url.Values) string {
	if len(query) == 0 {
		return c.baseURL + path
	}
	return c.baseURL + path + "?" + query.Encode()
}

func (c *Client) do(
	ctx context.Context,
	method string,
	path string,
	query url.Values,
	headers map[string]string,
	body io.Reader,
	contentLength int64,
	auth bool,
) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.buildURL(path, query), body)
	if err != nil {
		return nil, err
	}
	if contentLength >= 0 {
		req.ContentLength = contentLength
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if auth && c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		errBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return nil, &ClientError{
			StatusCode: resp.StatusCode,
			Body:       string(errBytes),
		}
	}
	return resp, nil
}

func (c *Client) getJSON(ctx context.Context, path string, query url.Values, accept string, out any) error {
	headers := map[string]string{}
	if accept != "" {
		headers["Accept"] = accept
	}
	resp, err := c.do(ctx, http.MethodGet, path, query, headers, nil, -1, false)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *Client) getBinary(ctx context.Context, path string, query url.Values, accept string) (*BinaryResponse, error) {
	headers := map[string]string{}
	if accept != "" {
		headers["Accept"] = accept
	}
	resp, err := c.do(ctx, http.MethodGet, path, query, headers, nil, -1, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return &BinaryResponse{
		ContentType: resp.Header.Get("Content-Type"),
		Data:        data,
	}, nil
}

// OpenAPI fetches the server's OpenAPI document (`GET /openapi.json`).
func (c *Client) OpenAPI(ctx context.Context) (map[string]any, error) {
	var spec map[string]any
	if err := c.getJSON(ctx, "/openapi.json", nil, "application/json", &spec); err != nil {
		return nil, err
	}
	return spec, nil
}

// ListSeries returns all indexed series summaries (`GET /api/series`).
func (c *Client) ListSeries(ctx context.Context) ([]SeriesSummary, error) {
	var list []SeriesSummary
	if err := c.getJSON(ctx, "/api/series", nil, "application/json", &list); err != nil {
		return nil, err
	}
	return list, nil
}

// GetSeries returns the summary for one series (`GET /api/series/{uid}`).
func (c *Client) GetSeries(ctx context.Context, seriesUID string) (*SeriesSummary, error) {
	if seriesUID == "" {
		return nil, errors.New("slicestream: seriesUID is required")
	}
	var summary SeriesSummary
	path := "/api/series/" + url.PathEscape(seriesUID)
	if err := c.getJSON(ctx, path, nil, "application/json", &summary); err != nil {
		return nil, err
	}
	return &summary, nil
}

// GetFrame fetches a single frame and parses its X-Slicestream-Frame-Info header
// (`GET /api/series/{uid}/frames/{index}`).
func (c *Client) GetFrame(ctx context.Context, seriesUID string, index int) (*FrameResponse, error) {
	if seriesUID == "" {
		return nil, errors.New("slicestream: seriesUID is required")
	}
	path := fmt.Sprintf("/api/series/%s/frames/%d", url.PathEscape(seriesUID), index)
	resp, err := c.do(ctx, http.MethodGet, path, nil, nil, nil, -1, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var info *FrameInfo
	if raw := resp.Header.Get("X-Slicestream-Frame-Info"); raw != "" {
		var parsed FrameInfo
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			return nil, fmt.Errorf("slicestream: invalid X-Slicestream-Frame-Info header: %w", err)
		}
		info = &parsed
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return &FrameResponse{Info: info, Data: data}, nil
}

// ListStudies lists studies with stability status and aggregate counts (`GET /api/studies`).
func (c *Client) ListStudies(ctx context.Context, opts *ListStudiesOptions) ([]StudyStatusRow, error) {
	q := url.Values{}
	if opts != nil {
		if opts.Stable != nil {
			q.Set("stable", strconv.FormatBool(*opts.Stable))
		}
		if opts.Limit > 0 {
			q.Set("limit", strconv.Itoa(opts.Limit))
		}
		if opts.Offset > 0 {
			q.Set("offset", strconv.Itoa(opts.Offset))
		}
	}
	var rows []StudyStatusRow
	if err := c.getJSON(ctx, "/api/studies", q, "application/json", &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

// GetStudy fetches stability status and aggregates for a single study (`GET /api/studies/{uid}`).
func (c *Client) GetStudy(ctx context.Context, studyUID string) (*StudyStatusRow, error) {
	if studyUID == "" {
		return nil, errors.New("slicestream: studyUID is required")
	}
	var row StudyStatusRow
	path := "/api/studies/" + url.PathEscape(studyUID)
	if err := c.getJSON(ctx, path, nil, "application/json", &row); err != nil {
		return nil, err
	}
	return &row, nil
}

// QIDOStudies searches studies (`GET /dicom-web/studies`).
func (c *Client) QIDOStudies(ctx context.Context, params url.Values) ([]DICOMDataset, error) {
	var results []DICOMDataset
	if err := c.getJSON(ctx, "/dicom-web/studies", params, "application/dicom+json", &results); err != nil {
		return nil, err
	}
	return results, nil
}

// QIDOSeries searches series (`GET /dicom-web/studies/{study}/series` or `/dicom-web/series`).
func (c *Client) QIDOSeries(ctx context.Context, studyUID string, params url.Values) ([]DICOMDataset, error) {
	path := "/dicom-web/series"
	if studyUID != "" {
		path = "/dicom-web/studies/" + url.PathEscape(studyUID) + "/series"
	}
	var results []DICOMDataset
	if err := c.getJSON(ctx, path, params, "application/dicom+json", &results); err != nil {
		return nil, err
	}
	return results, nil
}

// QIDOInstances searches instances at study/series/global scope.
func (c *Client) QIDOInstances(ctx context.Context, studyUID, seriesUID string, params url.Values) ([]DICOMDataset, error) {
	path := "/dicom-web/instances"
	if studyUID != "" && seriesUID != "" {
		path = fmt.Sprintf("/dicom-web/studies/%s/series/%s/instances", url.PathEscape(studyUID), url.PathEscape(seriesUID))
	} else if studyUID != "" {
		path = fmt.Sprintf("/dicom-web/studies/%s/instances", url.PathEscape(studyUID))
	}
	var results []DICOMDataset
	if err := c.getJSON(ctx, path, params, "application/dicom+json", &results); err != nil {
		return nil, err
	}
	return results, nil
}

// WADOMetadata retrieves DICOM+JSON metadata at study, series, or instance level.
func (c *Client) WADOMetadata(ctx context.Context, studyUID, seriesUID, sopUID string) ([]DICOMDataset, error) {
	if studyUID == "" {
		return nil, errors.New("slicestream: studyUID is required")
	}
	path := "/dicom-web/studies/" + url.PathEscape(studyUID) + "/metadata"
	if seriesUID != "" && sopUID != "" {
		path = fmt.Sprintf(
			"/dicom-web/studies/%s/series/%s/instances/%s/metadata",
			url.PathEscape(studyUID),
			url.PathEscape(seriesUID),
			url.PathEscape(sopUID),
		)
	} else if seriesUID != "" {
		path = fmt.Sprintf(
			"/dicom-web/studies/%s/series/%s/metadata",
			url.PathEscape(studyUID),
			url.PathEscape(seriesUID),
		)
	}
	var results []DICOMDataset
	if err := c.getJSON(ctx, path, nil, "application/dicom+json", &results); err != nil {
		return nil, err
	}
	return results, nil
}

// WADOFrame retrieves a single 1-based frame via WADO-RS
// (`GET /dicom-web/studies/{study}/series/{series}/instances/{sop}/frames/{frame}`).
// Defaults to frame 1 when frame <= 0 and "application/octet-stream" when accept is empty.
func (c *Client) WADOFrame(ctx context.Context, studyUID, seriesUID, sopUID string, frame int, accept string) (*BinaryResponse, error) {
	if studyUID == "" || seriesUID == "" || sopUID == "" {
		return nil, errors.New("slicestream: studyUID, seriesUID, and sopUID are required")
	}
	if frame <= 0 {
		frame = 1
	}
	if accept == "" {
		accept = "application/octet-stream"
	}
	path := fmt.Sprintf(
		"/dicom-web/studies/%s/series/%s/instances/%s/frames/%d",
		url.PathEscape(studyUID),
		url.PathEscape(seriesUID),
		url.PathEscape(sopUID),
		frame,
	)
	return c.getBinary(ctx, path, nil, accept)
}

func buildRenderQuery(window *WindowParam, viewport *ViewportParam, quality int) url.Values {
	q := url.Values{}
	if window != nil {
		w := strconv.FormatFloat(window.Center, 'g', -1, 64) + "," +
			strconv.FormatFloat(window.Width, 'g', -1, 64)
		if window.Function != "" {
			w += "," + window.Function
		}
		q.Set("window", w)
	}
	if viewport != nil {
		vp := fmt.Sprintf("%d,%d", viewport.Width, viewport.Height)
		if viewport.Crop != nil {
			vp += fmt.Sprintf(",%s,%s,%s,%s",
				strconv.FormatFloat(viewport.Crop.SX, 'g', -1, 64),
				strconv.FormatFloat(viewport.Crop.SY, 'g', -1, 64),
				strconv.FormatFloat(viewport.Crop.SW, 'g', -1, 64),
				strconv.FormatFloat(viewport.Crop.SH, 'g', -1, 64),
			)
		}
		q.Set("viewport", vp)
	}
	if quality > 0 {
		q.Set("quality", strconv.Itoa(quality))
	}
	return q
}

func renderAcceptHeader(format string, allowMultipart bool) string {
	switch strings.ToLower(format) {
	case "":
		return "*/*"
	case "png", "image/png":
		if allowMultipart {
			return `image/png, multipart/related; type="image/png"`
		}
		return "image/png"
	case "jpeg", "jpg", "image/jpeg":
		if allowMultipart {
			return `image/jpeg, multipart/related; type="image/jpeg"`
		}
		return "image/jpeg"
	default:
		return format
	}
}

func joinFrameList(frames []int) string {
	parts := make([]string, len(frames))
	for i, f := range frames {
		parts[i] = strconv.Itoa(f)
	}
	return strings.Join(parts, ",")
}

// WADORendered retrieves rendered JPEG/PNG images at study, series, instance,
// or frames scope (`/rendered`).
func (c *Client) WADORendered(ctx context.Context, req RenderRequest) (*BinaryResponse, error) {
	if req.StudyUID == "" {
		return nil, errors.New("slicestream: StudyUID is required")
	}
	path := "/dicom-web/studies/" + url.PathEscape(req.StudyUID) + "/rendered"
	if req.SeriesUID != "" && req.SOPUID != "" && len(req.Frames) > 0 {
		path = fmt.Sprintf(
			"/dicom-web/studies/%s/series/%s/instances/%s/frames/%s/rendered",
			url.PathEscape(req.StudyUID),
			url.PathEscape(req.SeriesUID),
			url.PathEscape(req.SOPUID),
			joinFrameList(req.Frames),
		)
	} else if req.SeriesUID != "" && req.SOPUID != "" {
		path = fmt.Sprintf(
			"/dicom-web/studies/%s/series/%s/instances/%s/rendered",
			url.PathEscape(req.StudyUID),
			url.PathEscape(req.SeriesUID),
			url.PathEscape(req.SOPUID),
		)
	} else if req.SeriesUID != "" {
		path = fmt.Sprintf(
			"/dicom-web/studies/%s/series/%s/rendered",
			url.PathEscape(req.StudyUID),
			url.PathEscape(req.SeriesUID),
		)
	}

	q := buildRenderQuery(req.Window, req.Viewport, req.Quality)
	accept := renderAcceptHeader(req.Format, true)
	return c.getBinary(ctx, path, q, accept)
}

// WADOThumbnail retrieves a thumbnail JPEG/PNG image at study, series,
// instance, or single-frame scope (`/thumbnail`).
func (c *Client) WADOThumbnail(ctx context.Context, req ThumbnailRequest) (*BinaryResponse, error) {
	if req.StudyUID == "" {
		return nil, errors.New("slicestream: StudyUID is required")
	}
	path := "/dicom-web/studies/" + url.PathEscape(req.StudyUID) + "/thumbnail"
	if req.SeriesUID != "" && req.SOPUID != "" && req.Frame > 0 {
		path = fmt.Sprintf(
			"/dicom-web/studies/%s/series/%s/instances/%s/frames/%d/thumbnail",
			url.PathEscape(req.StudyUID),
			url.PathEscape(req.SeriesUID),
			url.PathEscape(req.SOPUID),
			req.Frame,
		)
	} else if req.SeriesUID != "" && req.SOPUID != "" {
		path = fmt.Sprintf(
			"/dicom-web/studies/%s/series/%s/instances/%s/thumbnail",
			url.PathEscape(req.StudyUID),
			url.PathEscape(req.SeriesUID),
			url.PathEscape(req.SOPUID),
		)
	} else if req.SeriesUID != "" {
		path = fmt.Sprintf(
			"/dicom-web/studies/%s/series/%s/thumbnail",
			url.PathEscape(req.StudyUID),
			url.PathEscape(req.SeriesUID),
		)
	}

	q := buildRenderQuery(req.Window, req.Viewport, req.Quality)
	accept := renderAcceptHeader(req.Format, false)
	return c.getBinary(ctx, path, q, accept)
}

func randomBoundary() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "slicestream-" + hex.EncodeToString(b[:]), nil
}

// STOWInstance uploads one DICOM Part-10 instance via STOW-RS
// (`POST /dicom-web/studies` or `POST /dicom-web/studies/{studyUID}`) using
// `multipart/related; type="application/dicom"` without copying dicomBytes.
func (c *Client) STOWInstance(ctx context.Context, dicomBytes []byte, studyUID string) (DICOMDataset, error) {
	if len(dicomBytes) == 0 {
		return nil, errors.New("slicestream: dicomBytes cannot be empty")
	}
	boundary, err := randomBoundary()
	if err != nil {
		return nil, err
	}

	headerPart := fmt.Sprintf("--%s\r\nContent-Type: application/dicom\r\n\r\n", boundary)
	footerPart := fmt.Sprintf("\r\n--%s--\r\n", boundary)
	body := io.MultiReader(
		strings.NewReader(headerPart),
		bytes.NewReader(dicomBytes),
		strings.NewReader(footerPart),
	)
	totalLen := int64(len(headerPart)) + int64(len(dicomBytes)) + int64(len(footerPart))

	path := "/dicom-web/studies"
	if studyUID != "" {
		path = "/dicom-web/studies/" + url.PathEscape(studyUID)
	}

	headers := map[string]string{
		"Content-Type": fmt.Sprintf(`multipart/related; type="application/dicom"; boundary=%s`, boundary),
		"Accept":       "application/dicom+json",
	}
	resp, err := c.do(ctx, http.MethodPost, path, nil, headers, body, totalLen, true)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result DICOMDataset
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result, nil
}

// PostInstance uploads one DICOM Part-10 instance (`POST /api/instances`).
func (c *Client) PostInstance(ctx context.Context, dicomBytes []byte) (map[string]any, error) {
	if len(dicomBytes) == 0 {
		return nil, errors.New("slicestream: dicomBytes cannot be empty")
	}
	headers := map[string]string{
		"Content-Type": "application/dicom",
		"Accept":       "application/json",
	}
	resp, err := c.do(
		ctx,
		http.MethodPost,
		"/api/instances",
		nil,
		headers,
		bytes.NewReader(dicomBytes),
		int64(len(dicomBytes)),
		true,
	)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result, nil
}
