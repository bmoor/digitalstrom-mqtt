package digitalstrom

import "testing"

func TestApartmentStatusDecodesOptionalZoneMotion(t *testing.T) {
	response := map[string]any{
		"id": "apartment-1",
		"included": map[string]any{
			"zones": []any{
				map[string]any{
					"id":   "42",
					"type": "zoneStatus",
					"attributes": map[string]any{
						"measurements": map[string]any{"motion": true},
					},
				},
				map[string]any{
					"id":         "7",
					"type":       "zoneStatus",
					"attributes": map[string]any{},
				},
				map[string]any{
					"id":   "9",
					"type": "zoneStatus",
					"attributes": map[string]any{
						"measurements": map[string]any{"motion": false},
					},
				},
			},
		},
	}

	status, err := wrapApiResponse[ApartmentStatus](response, nil)
	if err != nil {
		t.Fatalf("expected apartment status to decode: %v", err)
	}
	if len(status.Included.Zones) != 3 {
		t.Fatalf("expected three zone statuses, got %d", len(status.Included.Zones))
	}
	if status.Included.Zones[0].Attributes.Measurements.Motion == nil || !*status.Included.Zones[0].Attributes.Measurements.Motion {
		t.Fatal("expected zone motion to decode as true")
	}
	if status.Included.Zones[1].Attributes.Measurements.Motion != nil {
		t.Fatal("expected a missing motion measurement to remain distinguishable from false")
	}
	if status.Included.Zones[2].Attributes.Measurements.Motion == nil || *status.Included.Zones[2].Attributes.Measurements.Motion {
		t.Fatal("expected explicit false motion measurement to decode as false")
	}
}
