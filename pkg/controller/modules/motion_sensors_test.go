package modules

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gaetancollaud/digitalstrom-mqtt/pkg/digitalstrom"
	"github.com/gaetancollaud/digitalstrom-mqtt/pkg/homeassistant"
)

type motionPublish struct {
	topic   string
	message string
}

type motionTestMQTTClient struct {
	prefix     string
	publishes  []motionPublish
	publishErr error
}

type orderedMotionMQTTClient struct {
	motionTestMQTTClient

	mu                  sync.Mutex
	firstPublishStarted chan struct{}
	releaseFirstPublish chan struct{}
	publishCalls        int
	orderedPublishes    []motionPublish
}

func (c *orderedMotionMQTTClient) Publish(topic string, message interface{}) error {
	c.mu.Lock()
	publishCall := c.publishCalls
	c.publishCalls++
	c.mu.Unlock()

	if publishCall == 0 {
		close(c.firstPublishStarted)
		<-c.releaseFirstPublish
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.orderedPublishes = append(c.orderedPublishes, motionPublish{topic: topic, message: fmt.Sprint(message)})
	return nil
}

func (c *orderedMotionMQTTClient) publishes() []motionPublish {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]motionPublish(nil), c.orderedPublishes...)
}

func (c *motionTestMQTTClient) Connect() error    { return nil }
func (c *motionTestMQTTClient) Disconnect() error { return nil }
func (c *motionTestMQTTClient) Publish(topic string, message interface{}) error {
	c.publishes = append(c.publishes, motionPublish{topic: topic, message: fmt.Sprint(message)})
	return c.publishErr
}
func (c *motionTestMQTTClient) PublishAndRetain(topic string, message interface{}) error {
	return c.Publish(topic, message)
}
func (c *motionTestMQTTClient) Subscribe(string, pahomqtt.MessageHandler) error { return nil }
func (c *motionTestMQTTClient) GetFullTopic(topic string) string {
	if c.prefix == "" {
		return topic
	}
	return c.prefix + "/" + topic
}
func (c *motionTestMQTTClient) ServerStatusTopic() string  { return c.GetFullTopic("server/status") }
func (c *motionTestMQTTClient) RawClient() pahomqtt.Client { return nil }

type motionRegistryStub struct {
	digitalstrom.Registry
	zones            []digitalstrom.Zone
	zonesErr         error
	statuses         []digitalstrom.ZoneStatus
	statusesErr      error
	callbackID       string
	callback         digitalstrom.ZoneChangeCallback
	subscribeErr     error
	unsubscribed     string
	unsubscribeCalls int
	unsubscribeErr   error
}

func (r *motionRegistryStub) GetZones() ([]digitalstrom.Zone, error) { return r.zones, r.zonesErr }
func (r *motionRegistryStub) GetZoneStatuses() ([]digitalstrom.ZoneStatus, error) {
	return r.statuses, r.statusesErr
}
func (r *motionRegistryStub) ZoneChangeSubscribe(id string, callback digitalstrom.ZoneChangeCallback) error {
	r.callbackID = id
	r.callback = callback
	return r.subscribeErr
}
func (r *motionRegistryStub) ZoneChangeUnsubscribe(id string) error {
	r.unsubscribed = id
	r.unsubscribeCalls++
	if r.unsubscribeErr != nil {
		return r.unsubscribeErr
	}
	if r.callbackID == id {
		r.callback = nil
	}
	return nil
}

func TestMotionModuleUsesModernZoneMeasurements(t *testing.T) {
	mqttClient := &motionTestMQTTClient{prefix: "digitalstrom"}
	registry := &motionRegistryStub{
		zones: []digitalstrom.Zone{
			{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}},
			{ZoneId: "7", Attributes: digitalstrom.ZoneAttributes{Name: "Hallway"}},
		},
		statuses: []digitalstrom.ZoneStatus{
			motionZoneStatus("42", true),
			{ZoneId: "7"},
		},
	}
	module := &MotionSensorModule{
		mqttClient:   mqttClient,
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}

	if err := module.Start(); err != nil {
		t.Fatalf("expected motion module to start: %v", err)
	}
	if len(module.motionZones) != 1 {
		t.Fatalf("expected one motion-capable zone, got %d", len(module.motionZones))
	}
	if registry.callbackID != motionSensors || registry.callback == nil {
		t.Fatal("expected the module to subscribe to modern zone status changes")
	}
	assertMotionPublish(t, mqttClient.publishes, 0, "motion_sensors/zone_42/motion/state", motionStateOn)
}

func TestMotionModuleStartReturnsDependencyErrors(t *testing.T) {
	tests := []struct {
		name     string
		registry *motionRegistryStub
	}{
		{
			name:     "zones",
			registry: &motionRegistryStub{zonesErr: errors.New("zones unavailable")},
		},
		{
			name: "zone statuses",
			registry: &motionRegistryStub{
				zones:       []digitalstrom.Zone{{ZoneId: "42"}},
				statusesErr: errors.New("zone statuses unavailable"),
			},
		},
		{
			name: "subscription",
			registry: &motionRegistryStub{
				zones:        []digitalstrom.Zone{{ZoneId: "42"}},
				statuses:     []digitalstrom.ZoneStatus{motionZoneStatus("42", false)},
				subscribeErr: errors.New("subscription unavailable"),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			module := &MotionSensorModule{
				mqttClient:   &motionTestMQTTClient{},
				zoneRegistry: test.registry,
				motionZones:  make(map[string]motionZone),
			}
			if err := module.Start(); err == nil {
				t.Fatal("expected motion module startup error")
			}
		})
	}
}

func TestMotionModulePublishesOffImmediatelyAfterZoneChange(t *testing.T) {
	mqttClient := &motionTestMQTTClient{}
	registry := &motionRegistryStub{
		zones:    []digitalstrom.Zone{{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}}},
		statuses: []digitalstrom.ZoneStatus{motionZoneStatus("42", true)},
	}
	module := &MotionSensorModule{
		mqttClient:   mqttClient,
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}
	if err := module.Start(); err != nil {
		t.Fatalf("expected motion module to start: %v", err)
	}

	registry.callback("42", motionZoneStatus("42", true), motionZoneStatus("42", false))

	assertMotionPublish(t, mqttClient.publishes, 1, "motion_sensors/zone_42/motion/state", motionStateOff)
}

func TestMotionModulePublishesSubscribedChangesAfterInitialState(t *testing.T) {
	mqttClient := &orderedMotionMQTTClient{
		firstPublishStarted: make(chan struct{}),
		releaseFirstPublish: make(chan struct{}),
	}
	registry := &motionRegistryStub{
		zones:    []digitalstrom.Zone{{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}}},
		statuses: []digitalstrom.ZoneStatus{motionZoneStatus("42", false)},
	}
	module := &MotionSensorModule{
		mqttClient:   mqttClient,
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}

	startDone := make(chan error, 1)
	go func() {
		startDone <- module.Start()
	}()
	<-mqttClient.firstPublishStarted

	changeDone := make(chan struct{})
	go func() {
		registry.callback("42", motionZoneStatus("42", false), motionZoneStatus("42", true))
		close(changeDone)
	}()
	close(mqttClient.releaseFirstPublish)

	if err := <-startDone; err != nil {
		t.Fatalf("expected motion module to start: %v", err)
	}
	<-changeDone

	publishes := mqttClient.publishes()
	assertMotionPublish(t, publishes, 0, "motion_sensors/zone_42/motion/state", motionStateOff)
	assertMotionPublish(t, publishes, 1, "motion_sensors/zone_42/motion/state", motionStateOn)
}

func TestMotionModuleFailsStartAndUnsubscribesWhenInitialPublishFails(t *testing.T) {
	publishErr := errors.New("MQTT unavailable")
	mqttClient := &motionTestMQTTClient{publishErr: publishErr}
	registry := &motionRegistryStub{
		zones:    []digitalstrom.Zone{{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}}},
		statuses: []digitalstrom.ZoneStatus{motionZoneStatus("42", true)},
	}
	module := &MotionSensorModule{
		mqttClient:   mqttClient,
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}

	err := module.Start()
	if !errors.Is(err, publishErr) {
		t.Fatalf("expected initial publish error, got %v", err)
	}
	if registry.unsubscribed != motionSensors {
		t.Fatalf("expected failed start to remove motion subscription, got %q", registry.unsubscribed)
	}
}

func TestMotionModuleReportsCleanupFailureAfterInitialPublishFailure(t *testing.T) {
	publishErr := errors.New("MQTT unavailable")
	unsubscribeErr := errors.New("registry cleanup failed")
	mqttClient := &motionTestMQTTClient{publishErr: publishErr}
	registry := &motionRegistryStub{
		zones:          []digitalstrom.Zone{{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}}},
		statuses:       []digitalstrom.ZoneStatus{motionZoneStatus("42", true)},
		unsubscribeErr: unsubscribeErr,
	}
	module := &MotionSensorModule{
		mqttClient:   mqttClient,
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}

	err := module.Start()
	if !errors.Is(err, publishErr) {
		t.Fatalf("expected initial publish error, got %v", err)
	}
	if !errors.Is(err, unsubscribeErr) {
		t.Fatalf("expected cleanup error, got %v", err)
	}
	if registry.unsubscribed != motionSensors {
		t.Fatalf("expected failed start to attempt subscription cleanup, got %q", registry.unsubscribed)
	}
}

func TestMotionModuleWithoutMotionMeasurementsDoesNotSubscribe(t *testing.T) {
	registry := &motionRegistryStub{
		zones:    []digitalstrom.Zone{{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}}},
		statuses: []digitalstrom.ZoneStatus{{ZoneId: "42"}},
	}
	module := &MotionSensorModule{
		mqttClient:   &motionTestMQTTClient{},
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}

	if err := module.Start(); err != nil {
		t.Fatalf("expected module without motion zones to start: %v", err)
	}
	if registry.callback != nil {
		t.Fatal("expected module without motion zones not to subscribe")
	}
	if registry.unsubscribed != motionSensors {
		t.Fatalf("expected unused motion subscription to be removed, got %q", registry.unsubscribed)
	}
}

func TestMotionModuleIgnoresUnchangedMotionState(t *testing.T) {
	mqttClient := &motionTestMQTTClient{}
	registry := &motionRegistryStub{
		zones:    []digitalstrom.Zone{{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}}},
		statuses: []digitalstrom.ZoneStatus{motionZoneStatus("42", true)},
	}
	module := &MotionSensorModule{
		mqttClient:   mqttClient,
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}
	if err := module.Start(); err != nil {
		t.Fatalf("expected motion module to start: %v", err)
	}

	registry.callback("42", motionZoneStatus("42", true), motionZoneStatus("42", true))

	if len(mqttClient.publishes) != 1 {
		t.Fatalf("expected only the initial motion publish, got %d publishes", len(mqttClient.publishes))
	}
}

func TestMotionModulePublishesOffWhenMotionMeasurementIsRemoved(t *testing.T) {
	mqttClient := &motionTestMQTTClient{}
	registry := &motionRegistryStub{
		zones:    []digitalstrom.Zone{{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}}},
		statuses: []digitalstrom.ZoneStatus{motionZoneStatus("42", true)},
	}
	module := &MotionSensorModule{
		mqttClient:   mqttClient,
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}
	if err := module.Start(); err != nil {
		t.Fatalf("expected motion module to start: %v", err)
	}

	registry.callback("42", motionZoneStatus("42", true), digitalstrom.ZoneStatus{ZoneId: "42"})

	assertMotionPublish(t, mqttClient.publishes, 1, "motion_sensors/zone_42/motion/state", motionStateOff)
	if _, exists := module.motionZones["42"]; exists {
		t.Fatal("expected zone without a motion measurement to be removed from the active motion zones")
	}
	if _, exists := module.restartRequiredZones["42"]; !exists {
		t.Fatal("expected the removed motion zone to be marked as requiring a restart")
	}
}

func TestMotionModuleRequiresRestartForNewMotionZone(t *testing.T) {
	mqttClient := &motionTestMQTTClient{}
	registry := &motionRegistryStub{
		zones:    []digitalstrom.Zone{{ZoneId: "42", Attributes: digitalstrom.ZoneAttributes{Name: "Entryway"}}},
		statuses: []digitalstrom.ZoneStatus{motionZoneStatus("42", false)},
	}
	module := &MotionSensorModule{
		mqttClient:   mqttClient,
		zoneRegistry: registry,
		motionZones:  make(map[string]motionZone),
	}
	if err := module.Start(); err != nil {
		t.Fatalf("expected motion module to start: %v", err)
	}

	registry.callback("7", digitalstrom.ZoneStatus{ZoneId: "7"}, motionZoneStatus("7", true))
	registry.callback("7", motionZoneStatus("7", true), motionZoneStatus("7", false))

	if len(mqttClient.publishes) != 1 {
		t.Fatalf("expected an unknown motion zone not to publish without discovery, got %d publishes", len(mqttClient.publishes))
	}
	if _, exists := module.motionZones["7"]; exists {
		t.Fatal("expected new motion zone to require a restart before becoming active")
	}
	if _, exists := module.restartRequiredZones["7"]; !exists {
		t.Fatal("expected the new motion zone to be marked as requiring a restart")
	}
}

func TestMotionHomeAssistantEntityRepresentsZone(t *testing.T) {
	module := &MotionSensorModule{
		mqttClient: &motionTestMQTTClient{prefix: "digitalstrom"},
		motionZones: map[string]motionZone{
			"42": {id: "42", name: "Entryway"},
		},
	}

	configs, err := module.GetHomeAssistantEntities()
	if err != nil {
		t.Fatalf("expected Home Assistant config: %v", err)
	}
	if len(configs) != 1 {
		t.Fatalf("expected one Home Assistant config, got %d", len(configs))
	}
	if configs[0].Domain != homeassistant.BinarySensor || configs[0].DeviceId != "digitalstrom_zone_42" {
		t.Fatalf("unexpected discovery identity: %#v", configs[0])
	}
	config, ok := configs[0].Config.(*homeassistant.BinarySensorConfig)
	if !ok {
		t.Fatalf("expected binary sensor config, got %T", configs[0].Config)
	}
	if config.Device.Name != "Entryway" || config.UniqueId != "digitalstrom_zone_42_motion" {
		t.Fatalf("unexpected zone device config: %#v", config)
	}
	if config.StateTopic != "digitalstrom/motion_sensors/zone_42/motion/state" {
		t.Fatalf("unexpected state topic: %s", config.StateTopic)
	}
	if config.DeviceClass != "motion" || config.PayloadOn != motionStateOn || config.PayloadOff != motionStateOff {
		t.Fatalf("unexpected motion binary sensor contract: %#v", config)
	}
	if config.Icon != "mdi:motion-sensor" {
		t.Fatalf("unexpected motion icon: %s", config.Icon)
	}
}

func TestMotionHomeAssistantEntitiesAreSortedByZoneID(t *testing.T) {
	module := &MotionSensorModule{
		mqttClient: &motionTestMQTTClient{},
		motionZones: map[string]motionZone{
			"9": {id: "9", name: "Office"},
			"2": {id: "2", name: "Entryway"},
		},
	}

	configs, err := module.GetHomeAssistantEntities()
	if err != nil {
		t.Fatalf("expected Home Assistant configs: %v", err)
	}
	if len(configs) != 2 {
		t.Fatalf("expected two Home Assistant configs, got %d", len(configs))
	}
	if configs[0].DeviceId != "digitalstrom_zone_2" || configs[1].DeviceId != "digitalstrom_zone_9" {
		t.Fatalf("expected stable zone order, got %q then %q", configs[0].DeviceId, configs[1].DeviceId)
	}
}

func TestMotionModuleUnsubscribesOnStop(t *testing.T) {
	registry := &motionRegistryStub{}
	module := &MotionSensorModule{
		zoneRegistry: registry,
		subscribed:   true,
		motionZones: map[string]motionZone{
			"42": {id: "42", name: "Entryway"},
		},
	}
	if err := module.Stop(); err != nil {
		t.Fatalf("expected motion module to stop: %v", err)
	}
	if registry.unsubscribed != motionSensors {
		t.Fatalf("expected motion subscription to be removed, got %q", registry.unsubscribed)
	}
	if err := module.Stop(); err != nil {
		t.Fatalf("expected repeated stop to be harmless: %v", err)
	}
	if registry.unsubscribeCalls != 1 {
		t.Fatalf("expected exactly one unsubscribe call, got %d", registry.unsubscribeCalls)
	}
}

func motionZoneStatus(zoneID string, motion bool) digitalstrom.ZoneStatus {
	return digitalstrom.ZoneStatus{
		ZoneId: zoneID,
		Attributes: digitalstrom.ZoneStatusAttributes{
			Measurements: digitalstrom.ZoneStatusMeasurements{Motion: &motion},
		},
	}
}

func assertMotionPublish(t *testing.T, publishes []motionPublish, index int, topic string, message string) {
	t.Helper()
	if len(publishes) <= index {
		t.Fatalf("expected publish %d, got %d publishes", index, len(publishes))
	}
	if publishes[index].topic != topic || publishes[index].message != message {
		t.Fatalf("unexpected publish %d: %#v", index, publishes[index])
	}
}
