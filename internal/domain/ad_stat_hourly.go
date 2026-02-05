package domain

import "time"

type AdStatHourly struct {
	Date        time.Time `json:"Date"`
	Hour        uint8     `json:"Hour"`
	CabinetID   uint64    `json:"CabinetID"`
	AdID        uint64    `json:"AdID"`
	Impressions uint64    `json:"Impressions"`
	Clicks      uint64    `json:"Clicks"`
	Conversions uint64    `json:"Conversions"`
	Cost        float64   `json:"Cost"`
	Revenue     float64   `json:"Revenue"`
}
