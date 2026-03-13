package count

type Event struct {
	ReqID     string `json:"req_id"`
	ShortCode string `json:"short_code"`
	TSMS      uint64 `json:"ts_ms"`
}

type Batch struct {
	Events []Event `json:"events"`
}
