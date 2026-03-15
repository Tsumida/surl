package domain

type Status uint8

const (
	StatusDraft Status = iota
	StatusWorking
	StatusDisabled
	StatusDeleted
)

type Mapping struct {
	ID         uint64
	ShortCode  string
	Status     Status
	LongURL    string
	ExpireAt   uint64
	ClickCount uint64
	CreatedAt  uint64
	UpdatedAt  uint64
	DeletedAt  uint64
	Version    uint64
}

func (m *Mapping) Clone() *Mapping {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

func (m *Mapping) IsExpired(nowMS uint64) bool {
	if m == nil {
		return true
	}
	return m.ExpireAt != 0 && m.ExpireAt <= nowMS
}
