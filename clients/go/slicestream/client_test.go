package slicestream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func sampleFrameInfo() FrameInfo {
	wc := 40.0
	ww := 400.0
	return FrameInfo{
		Rows:                      512,
		Columns:                   512,
		BitsAllocated:             16,
		BitsStored:                12,
		SamplesPerPixel:           1,
		PixelRepresentation:       1,
		PhotometricInterpretation: "MONOCHROME2",
		TransferSyntax:            "1.2.840.10008.1.2.1",
		RescaleSlope:              1.0,
		RescaleIntercept:          -1024.0,
		WindowCenter:              &wc,
		WindowWidth:               &ww,
	}
}

func TestClientAllMethods(t *testing.T) {
	ctx := context.Background()
	desc := "Axial CT"
	mod := "CT"
	pname := "DOE^JOHN"
	sdate := "20260101"
	sdesc := "CHEST CT"
	stableAt := "2026-01-01T12:01:00Z"

	frameInfo := sampleFrameInfo()
	seriesItem := SeriesSummary{
		UID:         "1.2.3.100",
		Description: &desc,
		Modality:    &mod,
		SliceCount:  120,
		First:       frameInfo,
	}
	studyItem := StudyStatusRow{
		StudyUID:         "1.2.3",
		PatientID:        "PAT-001",
		PatientName:      &pname,
		StudyDate:        &sdate,
		StudyDescription: &sdesc,
		SeriesCount:      1,
		InstanceCount:    120,
		SizeBytes:        65536000,
		Stable:           true,
		StableAt:         &stableAt,
		CreatedAt:        "2026-01-01T12:00:00Z",
		UpdatedAt:        "2026-01-01T12:00:00Z",
	}

	type recorded struct {
		method string
		url    string
		header http.Header
		body   []byte
	}
	var last recorded

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		last = recorded{
			method: r.Method,
			url:    r.URL.RequestURI(),
			header: r.Header.Clone(),
			body:   body,
		}

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/openapi.json":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"openapi": "3.1.0"})

		case r.Method == http.MethodGet && r.URL.Path == "/api/series":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]SeriesSummary{seriesItem})

		case r.Method == http.MethodGet && r.URL.Path == "/api/series/1.2.3.100":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(seriesItem)

		case r.Method == http.MethodGet && r.URL.Path == "/api/series/1.2.3.100/frames/4":
			infoBytes, _ := json.Marshal(frameInfo)
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("X-Slicestream-Frame-Info", string(infoBytes))
			_, _ = w.Write([]byte{0x10, 0x20, 0x30, 0x40})

		case r.Method == http.MethodGet && r.URL.Path == "/api/studies":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]StudyStatusRow{studyItem})

		case r.Method == http.MethodGet && r.URL.Path == "/api/studies/1.2.3":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(studyItem)

		case r.Method == http.MethodGet && r.URL.Path == "/api/studies/missing":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("study not found"))

		case r.Method == http.MethodGet && (r.URL.Path == "/dicom-web/studies" ||
			r.URL.Path == "/dicom-web/series" ||
			r.URL.Path == "/dicom-web/studies/1.2.3/series" ||
			r.URL.Path == "/dicom-web/studies/1.2.3/series/1.2.3.100/instances" ||
			r.URL.Path == "/dicom-web/studies/1.2.3/metadata" ||
			r.URL.Path == "/dicom-web/studies/1.2.3/series/1.2.3.100/metadata" ||
			r.URL.Path == "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/metadata"):
			w.Header().Set("Content-Type", "application/dicom+json")
			_ = json.NewEncoder(w).Encode([]DICOMDataset{
				{"0020000D": map[string]any{"vr": "UI", "Value": []string{"1.2.3"}}},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/frames/2":
			w.Header().Set("Content-Type", "image/jphc; transfer-syntax=1.2.840.10008.1.2.4.202")
			_, _ = w.Write([]byte{0xff, 0x4f, 0xff, 0x51})

		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/rendered"):
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write([]byte{0x89, 0x50, 0x4e, 0x47})

		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/thumbnail"):
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write([]byte{0xff, 0xd8, 0xff})

		case r.Method == http.MethodPost && (r.URL.Path == "/dicom-web/studies" || r.URL.Path == "/dicom-web/studies/1.2.3"):
			if r.Header.Get("Authorization") != "Bearer tok-123" {
				w.Header().Set("WWW-Authenticate", "Bearer")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte("unauthorized"))
				return
			}
			w.Header().Set("Content-Type", "application/dicom+json")
			_ = json.NewEncoder(w).Encode(DICOMDataset{
				"00081190": map[string]any{"vr": "UR", "Value": []string{"http://localhost/dicom-web/studies/1.2.3"}},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/api/instances":
			if r.Header.Get("Authorization") != "Bearer tok-123" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte("unauthorized"))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "stored"})

		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("not found"))
		}
	}))
	defer srv.Close()

	customHTTP := &http.Client{}
	client := NewClient(srv.URL+"/", WithBearerToken("tok-123"), WithHTTPClient(customHTTP))

	// OpenAPI
	spec, err := client.OpenAPI(ctx)
	if err != nil {
		t.Fatalf("OpenAPI: %v", err)
	}
	if spec["openapi"] != "3.1.0" {
		t.Fatalf("unexpected spec: %v", spec)
	}

	// ListSeries & GetSeries
	series, err := client.ListSeries(ctx)
	if err != nil || len(series) != 1 || series[0].UID != "1.2.3.100" {
		t.Fatalf("ListSeries: %v, %+v", err, series)
	}
	gotSeries, err := client.GetSeries(ctx, "1.2.3.100")
	if err != nil || gotSeries.SliceCount != 120 {
		t.Fatalf("GetSeries: %v, %+v", err, gotSeries)
	}

	// GetFrame + X-Slicestream-Frame-Info
	fr, err := client.GetFrame(ctx, "1.2.3.100", 4)
	if err != nil {
		t.Fatalf("GetFrame: %v", err)
	}
	if fr.Info == nil || fr.Info.Rows != 512 || fr.Info.RescaleIntercept != -1024.0 {
		t.Fatalf("unexpected FrameInfo: %+v", fr.Info)
	}
	if !bytes.Equal(fr.Data, []byte{0x10, 0x20, 0x30, 0x40}) {
		t.Fatalf("unexpected frame bytes: %x", fr.Data)
	}
	if last.header.Get("Authorization") != "" {
		t.Fatalf("expected no Authorization header on read route, got %q", last.header.Get("Authorization"))
	}

	// ListStudies & GetStudy
	stable := true
	studies, err := client.ListStudies(ctx, &ListStudiesOptions{Stable: &stable, Limit: 10, Offset: 20})
	if err != nil || len(studies) != 1 || !studies[0].Stable {
		t.Fatalf("ListStudies: %v, %+v", err, studies)
	}
	if last.url != "/api/studies?limit=10&offset=20&stable=true" {
		t.Fatalf("unexpected ListStudies URL: %s", last.url)
	}
	gotStudy, err := client.GetStudy(ctx, "1.2.3")
	if err != nil || gotStudy.PatientID != "PAT-001" {
		t.Fatalf("GetStudy: %v, %+v", err, gotStudy)
	}

	// QIDO-RS
	q := url.Values{}
	q.Set("PatientName", "DOE*")
	q.Set("includefield", "Modality")
	qStudies, err := client.QIDOStudies(ctx, q)
	if err != nil || len(qStudies) != 1 {
		t.Fatalf("QIDOStudies: %v, %+v", err, qStudies)
	}
	if last.header.Get("Accept") != "application/dicom+json" {
		t.Fatalf("expected application/dicom+json Accept, got %q", last.header.Get("Accept"))
	}

	if _, err := client.QIDOSeries(ctx, "1.2.3", nil); err != nil {
		t.Fatalf("QIDOSeries(study): %v", err)
	}
	if last.url != "/dicom-web/studies/1.2.3/series" {
		t.Fatalf("unexpected QIDOSeries URL: %s", last.url)
	}

	if _, err := client.QIDOSeries(ctx, "", nil); err != nil {
		t.Fatalf("QIDOSeries(all): %v", err)
	}
	if last.url != "/dicom-web/series" {
		t.Fatalf("unexpected QIDOSeries all URL: %s", last.url)
	}

	// WADO-RS metadata
	if _, err := client.WADOMetadata(ctx, "1.2.3", "", ""); err != nil {
		t.Fatalf("WADOMetadata(study): %v", err)
	}
	if last.url != "/dicom-web/studies/1.2.3/metadata" {
		t.Fatalf("unexpected metadata URL: %s", last.url)
	}
	if _, err := client.WADOMetadata(ctx, "1.2.3", "1.2.3.100", "1.2.3.100.1"); err != nil {
		t.Fatalf("WADOMetadata(instance): %v", err)
	}
	if last.url != "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/metadata" {
		t.Fatalf("unexpected instance metadata URL: %s", last.url)
	}

	// WADOFrame
	wFrame, err := client.WADOFrame(ctx, "1.2.3", "1.2.3.100", "1.2.3.100.1", 2, "image/jphc")
	if err != nil {
		t.Fatalf("WADOFrame: %v", err)
	}
	if last.header.Get("Accept") != "image/jphc" || !strings.HasPrefix(wFrame.ContentType, "image/jphc") {
		t.Fatalf("unexpected WADOFrame headers: req=%q resp=%q", last.header.Get("Accept"), wFrame.ContentType)
	}

	// WADORendered
	rendered, err := client.WADORendered(ctx, RenderRequest{
		StudyUID:  "1.2.3",
		SeriesUID: "1.2.3.100",
		SOPUID:    "1.2.3.100.1",
		Frames:    []int{1, 2},
		Format:    "png",
		Window:    &WindowParam{Center: 40, Width: 400, Function: "LINEAR"},
		Viewport:  &ViewportParam{Width: 512, Height: 512, Crop: &ViewportCrop{SX: 0, SY: 0, SW: 256, SH: 256}},
		Quality:   90,
	})
	if err != nil {
		t.Fatalf("WADORendered: %v", err)
	}
	if rendered.ContentType != "image/png" {
		t.Fatalf("unexpected rendered ContentType: %s", rendered.ContentType)
	}
	parsedRendered, _ := url.Parse(last.url)
	if parsedRendered.Path != "/dicom-web/studies/1.2.3/series/1.2.3.100/instances/1.2.3.100.1/frames/1,2/rendered" {
		t.Fatalf("unexpected rendered path: %s", parsedRendered.Path)
	}
	if parsedRendered.Query().Get("window") != "40,400,LINEAR" {
		t.Fatalf("unexpected window query: %s", parsedRendered.Query().Get("window"))
	}
	if parsedRendered.Query().Get("viewport") != "512,512,0,0,256,256" {
		t.Fatalf("unexpected viewport query: %s", parsedRendered.Query().Get("viewport"))
	}
	if parsedRendered.Query().Get("quality") != "90" {
		t.Fatalf("unexpected quality query: %s", parsedRendered.Query().Get("quality"))
	}

	// WADOThumbnail
	thumb, err := client.WADOThumbnail(ctx, ThumbnailRequest{
		StudyUID: "1.2.3",
		Format:   "jpeg",
		Viewport: &ViewportParam{Width: 128, Height: 128},
	})
	if err != nil {
		t.Fatalf("WADOThumbnail: %v", err)
	}
	if thumb.ContentType != "image/jpeg" || last.header.Get("Accept") != "image/jpeg" {
		t.Fatalf("unexpected thumbnail response/Accept: %s / %s", thumb.ContentType, last.header.Get("Accept"))
	}

	// STOWInstance
	dicomPayload := []byte("DICM-FAKE-INSTANCE")
	stowResp, err := client.STOWInstance(ctx, dicomPayload, "1.2.3")
	if err != nil {
		t.Fatalf("STOWInstance: %v", err)
	}
	if stowResp["00081190"] == nil {
		t.Fatalf("expected 00081190 in STOW response: %+v", stowResp)
	}
	if last.header.Get("Authorization") != "Bearer tok-123" {
		t.Fatalf("expected Bearer token on STOWInstance, got %q", last.header.Get("Authorization"))
	}
	ct := last.header.Get("Content-Type")
	if !strings.HasPrefix(ct, `multipart/related; type="application/dicom"; boundary=`) {
		t.Fatalf("unexpected STOW Content-Type: %q", ct)
	}
	if !bytes.Contains(last.body, dicomPayload) || !bytes.Contains(last.body, []byte("Content-Type: application/dicom\r\n\r\n")) {
		t.Fatalf("STOW multipart body missing part header or payload: %q", string(last.body))
	}

	// PostInstance
	postResp, err := client.PostInstance(ctx, dicomPayload)
	if err != nil || postResp["status"] != "stored" {
		t.Fatalf("PostInstance: %v, %+v", err, postResp)
	}

	// Error mapping -> *ClientError
	_, err = client.GetStudy(ctx, "missing")
	var cerr *ClientError
	if !errors.As(err, &cerr) {
		t.Fatalf("expected *ClientError, got %T (%v)", err, err)
	}
	if cerr.StatusCode != http.StatusNotFound || cerr.Body != "study not found" {
		t.Fatalf("unexpected ClientError: %+v", cerr)
	}

	// Unauthorized STOWInstance without token
	unauth := NewClient(srv.URL)
	_, err = unauth.STOWInstance(ctx, dicomPayload, "")
	if !errors.As(err, &cerr) || cerr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 ClientError, got %v", err)
	}
}
