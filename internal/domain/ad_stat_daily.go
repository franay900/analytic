package domain

import "time"

type AdStatDaily struct {
	AdID        uint64    `json:"ad_id"`
	Date        time.Time `json:"date"`
	Impressions uint64    `json:"impressions"`
	Clicks      uint64    `json:"clicks"`
	Conversions uint64    `json:"conversions"`
	Cost        float64   `json:"cost"`
	Revenue     float64   `json:"revenue"`
}
