package digitalstrom

import (
	"sync"
	"testing"
)

type registryStatusClientStub struct {
	Client
	status *ApartmentStatus
}

func (c *registryStatusClientStub) GetApartmentStatus() (*ApartmentStatus, error) {
	return c.status, nil
}

func TestRegistryFiresZoneChangeForChangedMotion(t *testing.T) {
	oldMotion := false
	newMotion := true
	client := &registryStatusClientStub{
		status: apartmentStatusWithMotion("42", &newMotion),
	}
	registry := NewRegistry(client).(*registry)
	registry.apartmentStatus = apartmentStatusWithMotion("42", &oldMotion)

	callbackCount := 0
	if err := registry.ZoneChangeSubscribe("test", func(zoneID string, oldStatus ZoneStatus, newStatus ZoneStatus) {
		callbackCount++
		if zoneID != "42" {
			t.Fatalf("unexpected zone ID: %s", zoneID)
		}
		if oldStatus.Attributes.Measurements.Motion == nil || *oldStatus.Attributes.Measurements.Motion {
			t.Fatal("expected old motion state to be false")
		}
		if newStatus.Attributes.Measurements.Motion == nil || !*newStatus.Attributes.Measurements.Motion {
			t.Fatal("expected new motion state to be true")
		}
	}); err != nil {
		t.Fatalf("expected callback subscription: %v", err)
	}

	if err := registry.updateApartmentStatusAndFireChangeEvents(); err != nil {
		t.Fatalf("expected apartment status update: %v", err)
	}
	if callbackCount != 1 {
		t.Fatalf("expected one zone callback, got %d", callbackCount)
	}
}

func TestRegistryDoesNotFireZoneChangeForUnchangedStatus(t *testing.T) {
	motion := false
	client := &registryStatusClientStub{
		status: apartmentStatusWithMotion("42", &motion),
	}
	registry := NewRegistry(client).(*registry)
	registry.apartmentStatus = apartmentStatusWithMotion("42", &motion)

	callbackCount := 0
	if err := registry.ZoneChangeSubscribe("test", func(string, ZoneStatus, ZoneStatus) {
		callbackCount++
	}); err != nil {
		t.Fatalf("expected callback subscription: %v", err)
	}

	if err := registry.updateApartmentStatusAndFireChangeEvents(); err != nil {
		t.Fatalf("expected apartment status update: %v", err)
	}
	if callbackCount != 0 {
		t.Fatalf("expected no zone callback, got %d", callbackCount)
	}
}

func TestRegistryZoneCallbackCanUnsubscribeItself(t *testing.T) {
	oldMotion := false
	newMotion := true
	client := &registryStatusClientStub{status: apartmentStatusWithMotion("42", &newMotion)}
	registry := NewRegistry(client).(*registry)
	registry.apartmentStatus = apartmentStatusWithMotion("42", &oldMotion)

	callbackCalled := false
	if err := registry.ZoneChangeSubscribe("self-removing", func(string, ZoneStatus, ZoneStatus) {
		callbackCalled = true
		if err := registry.ZoneChangeUnsubscribe("self-removing"); err != nil {
			t.Errorf("expected callback to unsubscribe itself: %v", err)
		}
	}); err != nil {
		t.Fatalf("expected callback subscription: %v", err)
	}

	if err := registry.updateApartmentStatusAndFireChangeEvents(); err != nil {
		t.Fatalf("expected apartment status update: %v", err)
	}
	if !callbackCalled {
		t.Fatal("expected zone callback to run")
	}
	if _, exists := registry.zoneChangeCallbacks["self-removing"]; exists {
		t.Fatal("expected callback to remove its subscription")
	}
}

func TestRegistryGetZoneStatusesBeforeInitialLoadReturnsError(t *testing.T) {
	registry := NewRegistry(nil).(*registry)

	if _, err := registry.GetZoneStatuses(); err == nil {
		t.Fatal("expected an error before apartment status is loaded")
	}
}

func TestRegistryZoneCallbacksAreConcurrentSafe(t *testing.T) {
	motion := false
	client := &registryStatusClientStub{status: apartmentStatusWithMotion("42", &motion)}
	registry := NewRegistry(client).(*registry)
	registry.apartmentStatus = apartmentStatusWithMotion("42", &motion)

	start := make(chan struct{})
	errors := make(chan error, 3)
	var workers sync.WaitGroup
	workers.Add(3)

	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 1000; i++ {
			if err := registry.ZoneChangeSubscribe("test", func(string, ZoneStatus, ZoneStatus) {}); err != nil {
				errors <- err
				return
			}
			if err := registry.ZoneChangeUnsubscribe("test"); err != nil {
				errors <- err
				return
			}
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 1000; i++ {
			if _, err := registry.GetZoneStatuses(); err != nil {
				errors <- err
				return
			}
			if _, err := registry.GetOutputValuesOfDevice("device-1"); err != nil {
				errors <- err
				return
			}
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 1000; i++ {
			if err := registry.updateApartmentStatusAndFireChangeEvents(); err != nil {
				errors <- err
				return
			}
		}
	}()

	close(start)
	workers.Wait()
	close(errors)
	for err := range errors {
		t.Fatalf("concurrent zone callback access failed: %v", err)
	}
}

func TestRegistryDeviceCallbacksAreConcurrentSafe(t *testing.T) {
	registry := NewRegistry(nil).(*registry)
	start := make(chan struct{})
	errors := make(chan error, 2)
	var workers sync.WaitGroup
	workers.Add(2)

	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 1000; i++ {
			if err := registry.DeviceChangeSubscribe("device-1", func(string, string, float64, float64) {}); err != nil {
				errors <- err
				return
			}
			if err := registry.DeviceChangeUnsubscribe("device-1"); err != nil {
				errors <- err
				return
			}
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 1000; i++ {
			if callback, exists := registry.getDeviceChangeCallback("device-1"); exists {
				callback("device-1", "output-1", 0, 1)
			}
		}
	}()

	close(start)
	workers.Wait()
	close(errors)
	for err := range errors {
		t.Fatalf("concurrent device callback access failed: %v", err)
	}
}

func apartmentStatusWithMotion(zoneID string, motion *bool) *ApartmentStatus {
	return &ApartmentStatus{
		Included: ApartmentStatusIncluded{
			Zones: []ZoneStatus{
				{
					ZoneId: zoneID,
					Attributes: ZoneStatusAttributes{
						Measurements: ZoneStatusMeasurements{Motion: motion},
					},
				},
			},
		},
	}
}
