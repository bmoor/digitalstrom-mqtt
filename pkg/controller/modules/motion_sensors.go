package modules

import (
	"errors"
	"fmt"
	"path"
	"sort"
	"sync"

	"github.com/gaetancollaud/digitalstrom-mqtt/pkg/config"
	"github.com/gaetancollaud/digitalstrom-mqtt/pkg/digitalstrom"
	"github.com/gaetancollaud/digitalstrom-mqtt/pkg/homeassistant"
	"github.com/gaetancollaud/digitalstrom-mqtt/pkg/mqtt"
	"github.com/rs/zerolog/log"
)

const (
	motionSensors  string = "motion_sensors"
	motionStateOn  string = "ON"
	motionStateOff string = "OFF"
)

type motionZone struct {
	id   string
	name string
}

// MotionSensorModule publishes zone-level motion measurements to MQTT and Home Assistant.
type MotionSensorModule struct {
	mqttClient   mqtt.Client
	dsRegistry   digitalstrom.Registry
	zoneRegistry digitalstrom.ZoneStatusRegistry

	// stateMu serializes initial state publishing with subscribed updates.
	stateMu              sync.Mutex
	subscribed           bool
	motionZones          map[string]motionZone
	restartRequiredZones map[string]struct{}
}

func (c *MotionSensorModule) Start() error {
	if c.zoneRegistry == nil {
		zoneRegistry, ok := c.dsRegistry.(digitalstrom.ZoneStatusRegistry)
		if !ok {
			return fmt.Errorf("DigitalStrom registry does not provide zone status")
		}
		c.zoneRegistry = zoneRegistry
	}

	zones, err := c.zoneRegistry.GetZones()
	if err != nil {
		return err
	}
	zoneNames := make(map[string]string, len(zones))
	for _, zone := range zones {
		zoneNames[zone.ZoneId] = zone.Attributes.Name
	}

	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	if err := c.zoneRegistry.ZoneChangeSubscribe(motionSensors, c.onZoneChange); err != nil {
		return err
	}
	c.subscribed = true
	log.Debug().Str("subscription", motionSensors).Msg("Subscribed to DigitalStrom motion zone changes")

	statuses, err := c.zoneRegistry.GetZoneStatuses()
	if err != nil {
		return c.failStart(err)
	}
	log.Debug().Int("statusCount", len(statuses)).Msg("Loaded initial DigitalStrom zone statuses for motion")
	c.motionZones = make(map[string]motionZone)
	c.restartRequiredZones = make(map[string]struct{})
	for _, status := range statuses {
		if status.Attributes.Measurements.Motion == nil {
			continue
		}
		name := zoneNames[status.ZoneId]
		if name == "" {
			name = fmt.Sprintf("Zone %s", status.ZoneId)
		}
		c.motionZones[status.ZoneId] = motionZone{id: status.ZoneId, name: name}
	}

	if len(c.motionZones) == 0 {
		if err := c.unsubscribe(); err != nil {
			return fmt.Errorf("error removing unused motion zone subscription: %w", err)
		}
		log.Info().Msg("No DigitalStrom zones with motion measurements found")
		return nil
	}

	for _, status := range statuses {
		if err := c.publishMotion(status); err != nil {
			return c.failStart(err)
		}
	}
	log.Info().Int("count", len(c.motionZones)).Msg("DigitalStrom motion zones found")
	return nil
}

func (c *MotionSensorModule) Stop() error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.unsubscribe()
}

func (c *MotionSensorModule) onZoneChange(_ string, oldStatus digitalstrom.ZoneStatus, status digitalstrom.ZoneStatus) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if !c.subscribed {
		return
	}

	oldMotion := oldStatus.Attributes.Measurements.Motion
	motion := status.Attributes.Measurements.Motion
	if motion == nil {
		if oldMotion == nil {
			return
		}
		zone, exists := c.motionZones[status.ZoneId]
		if !exists {
			delete(c.restartRequiredZones, status.ZoneId)
			return
		}
		delete(c.motionZones, status.ZoneId)
		c.restartRequiredZones[status.ZoneId] = struct{}{}
		log.Warn().
			Str("zoneId", zone.id).
			Str("zone", zone.name).
			Msg("DigitalStrom motion measurement removed; publishing OFF and requiring restart; retained discovery may require manual cleanup")
		if err := c.publishMotionState(zone, false); err != nil {
			c.logPublishError(zone, err)
		}
		return
	}
	if oldMotion != nil && *oldMotion == *motion {
		return
	}
	zone, exists := c.motionZones[status.ZoneId]
	if !exists {
		if _, alreadyReported := c.restartRequiredZones[status.ZoneId]; alreadyReported {
			return
		}
		c.restartRequiredZones[status.ZoneId] = struct{}{}
		log.Warn().
			Str("zoneId", status.ZoneId).
			Msg("DigitalStrom motion measurement discovered for an unknown zone; restart required for Home Assistant discovery")
		return
	}
	if err := c.publishMotionState(zone, *motion); err != nil {
		c.logPublishError(zone, err)
	}
}

func (c *MotionSensorModule) logPublishError(zone motionZone, err error) {
	log.Error().
		Err(err).
		Str("zoneId", zone.id).
		Str("zone", zone.name).
		Msg("Error publishing motion zone state")
}

func (c *MotionSensorModule) failStart(startErr error) error {
	if unsubscribeErr := c.unsubscribe(); unsubscribeErr != nil {
		return errors.Join(startErr,
			fmt.Errorf("error removing motion zone subscription: %w", unsubscribeErr))
	}
	return startErr
}

func (c *MotionSensorModule) unsubscribe() error {
	if !c.subscribed {
		return nil
	}
	if err := c.zoneRegistry.ZoneChangeUnsubscribe(motionSensors); err != nil {
		return err
	}
	c.subscribed = false
	log.Debug().Str("subscription", motionSensors).Msg("Unsubscribed from DigitalStrom motion zone changes")
	return nil
}

func (c *MotionSensorModule) publishMotion(status digitalstrom.ZoneStatus) error {
	zone, exists := c.motionZones[status.ZoneId]
	if !exists || status.Attributes.Measurements.Motion == nil {
		return nil
	}
	return c.publishMotionState(zone, *status.Attributes.Measurements.Motion)
}

func (c *MotionSensorModule) publishMotionState(zone motionZone, motion bool) error {
	state := motionStateOff
	if motion {
		state = motionStateOn
	}
	log.Debug().
		Str("zoneId", zone.id).
		Str("zone", zone.name).
		Bool("motion", motion).
		Msg("Publishing motion zone state")
	if err := c.mqttClient.Publish(c.motionStateTopic(zone), state); err != nil {
		return fmt.Errorf("error publishing motion state for zone %s: %w", zone.id, err)
	}
	return nil
}

func (c *MotionSensorModule) GetHomeAssistantEntities() ([]homeassistant.DiscoveryConfig, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	configs := make([]homeassistant.DiscoveryConfig, 0, len(c.motionZones))
	zoneIDs := make([]string, 0, len(c.motionZones))
	for zoneID := range c.motionZones {
		zoneIDs = append(zoneIDs, zoneID)
	}
	sort.Strings(zoneIDs)
	for _, zoneID := range zoneIDs {
		zone := c.motionZones[zoneID]
		deviceID := "digitalstrom_zone_" + zone.id
		entityConfig := &homeassistant.BinarySensorConfig{
			BaseConfig: homeassistant.BaseConfig{
				Device: homeassistant.Device{
					Identifiers: []string{deviceID},
					Model:       "DigitalStrom zone",
					Name:        zone.name,
				},
				Name:     "motion",
				UniqueId: deviceID + "_motion",
			},
			StateTopic:  c.mqttClient.GetFullTopic(c.motionStateTopic(zone)),
			DeviceClass: "motion",
			PayloadOn:   motionStateOn,
			PayloadOff:  motionStateOff,
			Icon:        "mdi:motion-sensor",
		}
		configs = append(configs, homeassistant.DiscoveryConfig{
			Domain:   homeassistant.BinarySensor,
			DeviceId: deviceID,
			ObjectId: "motion",
			Config:   entityConfig,
		})
	}
	return configs, nil
}

func (c *MotionSensorModule) motionStateTopic(zone motionZone) string {
	return path.Join(motionSensors, "zone_"+zone.id, "motion", mqtt.State)
}

func NewMotionSensorModule(mqttClient mqtt.Client, _ digitalstrom.Client, dsRegistry digitalstrom.Registry, _ *config.Config) Module {
	return &MotionSensorModule{
		mqttClient:           mqttClient,
		dsRegistry:           dsRegistry,
		motionZones:          make(map[string]motionZone),
		restartRequiredZones: make(map[string]struct{}),
	}
}

func init() {
	Register(motionSensors, NewMotionSensorModule)
}
