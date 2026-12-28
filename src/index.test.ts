import { describe, it, expect, vi, beforeEach } from "vitest";
import { EventEmitter } from "node:events";
import { createPlugin } from "./index.js";

class FakeMqttClient extends EventEmitter {
  connected = false;
  subscribeCalls: string[] = [];
  subscribe(topic: string, cb: (err: Error | null) => void): void {
    this.subscribeCalls.push(topic);
    cb(this.connected ? null : new Error("Connection closed"));
  }
  publish(_topic: string, _payload: unknown, cb?: (err: Error | null) => void): void {
    cb?.(null);
  }
  async endAsync(): Promise<void> {
    this.connected = false;
  }
}

let fakeClient: FakeMqttClient;

vi.mock("mqtt", () => ({
  default: { connect: vi.fn(() => fakeClient) },
}));

function build(baseTopic?: string) {
  const logger = { child: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() };
  const eventBus = { emit: vi.fn() };
  const deviceManager = {
    upsertFromDiscovery: vi.fn(),
    updateDeviceData: vi.fn(),
    updateDeviceStatus: vi.fn(),
    removeStaleDevices: vi.fn(),
    logSummary: vi.fn(),
  };
  const settings: Record<string, string> = {
    "integration.lora2mqtt.mqtt_url": "mqtt://broker",
    ...(baseTopic ? { "integration.lora2mqtt.base_topic": baseTopic } : {}),
  };
  const plugin = createPlugin({
    logger: logger as never,
    eventBus,
    settingsManager: { get: (k: string) => settings[k], set: vi.fn() },
    deviceManager,
    pluginDir: "/tmp",
  });
  return { plugin, eventBus, deviceManager };
}

/** Sowel starts before the broker: the first outcome is an error, not a connect. */
async function startWithBrokerDown(plugin: ReturnType<typeof build>["plugin"]) {
  const started = plugin.start();
  fakeClient.emit("error", new Error("EHOSTUNREACH"));
  await started;
}

describe("lora2mqtt plugin", () => {
  beforeEach(() => {
    fakeClient = new FakeMqttClient();
  });

  it("keeps a chip's and the soil's readings out of the room's (sowel spec 245)", async () => {
    const { plugin, deviceManager } = build();
    const started = plugin.start();
    fakeClient.connected = true;
    fakeClient.emit("connect");
    await started;

    const keys = ["temperature", "device_temperature", "soil_temperature", "humidity", "soil_moisture"];
    const data_keys = Object.fromEntries(keys.map((k) => [k, { type: "numeric", access: "r" }]));
    const nodes = [{ node_id: 7, friendly_name: "potager", data_keys, is_active: true }];
    fakeClient.emit("message", "lora2mqtt/bridge/devices", Buffer.from(JSON.stringify(nodes)));

    const device = deviceManager.upsertFromDiscovery.mock.calls[0][2];
    expect(device.data.map((d: { category: string }) => d.category)).toEqual([
      "temperature",
      "temperature_device",
      "temperature_soil",
      "humidity",
      "humidity_soil",
    ]);
  });

  it("declares a relay as on or off, with the order that switches it (sowel spec 264)", async () => {
    const { plugin, deviceManager } = build();
    const started = plugin.start();
    fakeClient.connected = true;
    fakeClient.emit("connect");
    await started;

    const data_keys = { state: { type: "binary", access: "rw" } };
    const nodes = [{ node_id: 8, friendly_name: "relais", data_keys, is_active: true }];
    fakeClient.emit("message", "lora2mqtt/bridge/devices", Buffer.from(JSON.stringify(nodes)));

    const device = deviceManager.upsertFromDiscovery.mock.calls[0][2];
    expect(device.data).toMatchObject([{ key: "state", category: "on_off_state" }]);
    expect(device.orders).toMatchObject([{ key: "state", category: "toggle_power" }]);
  });

  it("declares a gate's relay as on or off, and its order still triggers the gate (sowel spec 271)", async () => {
    const { plugin, deviceManager } = build();
    const started = plugin.start();
    fakeClient.connected = true;
    fakeClient.emit("connect");
    await started;

    const gate = { access: "rw", category: "gate_state" };
    const data_keys = {
      R1: { type: "binary", ...gate },
      R2: { type: "enum", values: ["ON", "OFF"], ...gate },
      R3: { type: "binary", ...gate, order_category: "toggle_power" },
      state: { type: "enum", access: "r", category: "gate_state", values: ["open", "closed"] },
    };
    const nodes = [{ node_id: 9, friendly_name: "portail", data_keys, is_active: true }];
    fakeClient.emit("message", "lora2mqtt/bridge/devices", Buffer.from(JSON.stringify(nodes)));

    const device = deviceManager.upsertFromDiscovery.mock.calls[0][2];
    expect(device.data).toMatchObject([
      { key: "R1", category: "on_off_state" },
      { key: "R2", category: "on_off_state" },
      { key: "R3", category: "on_off_state" },
      { key: "state", category: "opening_state" },
    ]);
    expect(device.orders).toMatchObject([
      { key: "R1", category: "gate_trigger" },
      { key: "R2", category: "gate_trigger" },
      { key: "R3", category: "toggle_power" },
    ]);
  });

  it("does not take a lamp's color temperature for its brightness (sowel spec 271)", async () => {
    const { plugin, deviceManager } = build();
    const started = plugin.start();
    fakeClient.connected = true;
    fakeClient.emit("connect");
    await started;

    const data_keys = {
      brightness: { type: "numeric", access: "rw" },
      color_temp: { type: "numeric", access: "rw" },
    };
    const nodes = [{ node_id: 10, friendly_name: "lampe", data_keys, is_active: true }];
    fakeClient.emit("message", "lora2mqtt/bridge/devices", Buffer.from(JSON.stringify(nodes)));

    const device = deviceManager.upsertFromDiscovery.mock.calls[0][2];
    expect(device.data).toMatchObject([
      { key: "brightness", category: "light_brightness" },
      { key: "color_temp", category: "light_color_temp" },
    ]);
    expect(device.orders).toMatchObject([
      { key: "brightness", category: "set_brightness" },
      { key: "color_temp", category: "set_color_temp" },
    ]);
  });

  it("subscribes and goes connected when the broker comes up after Sowel", async () => {
    const { plugin, eventBus } = build();
    await startWithBrokerDown(plugin);
    expect(fakeClient.subscribeCalls).toEqual([]);
    expect(plugin.getStatus()).toBe("disconnected");

    fakeClient.connected = true;
    fakeClient.emit("connect");

    expect(fakeClient.subscribeCalls.sort()).toEqual(
      ["lora2mqtt/+", "lora2mqtt/+/availability", "lora2mqtt/bridge/devices"].sort(),
    );
    expect(plugin.getStatus()).toBe("connected");
    expect(eventBus.emit).toHaveBeenCalledWith({
      type: "system.integration.connected",
      integrationId: "lora2mqtt",
    });
  });

  it("follows the socket down and up again", async () => {
    const { plugin } = build();
    const started = plugin.start();
    fakeClient.connected = true;
    fakeClient.emit("connect");
    await started;
    expect(plugin.getStatus()).toBe("connected");

    fakeClient.connected = false;
    fakeClient.emit("offline");
    expect(plugin.getStatus()).toBe("disconnected");

    fakeClient.connected = true;
    fakeClient.emit("connect");
    expect(plugin.getStatus()).toBe("connected");
  });

  it("calls the core's deviceManager with its integration id, not the base topic", async () => {
    const { plugin, deviceManager } = build("home/lora");
    const started = plugin.start();
    fakeClient.connected = true;
    fakeClient.emit("connect");
    await started;
    expect(fakeClient.subscribeCalls).toContain("home/lora/bridge/devices");

    const nodes = [{ node_id: 7, friendly_name: "portail", data_keys: {}, is_active: true }];
    fakeClient.emit("message", "home/lora/bridge/devices", Buffer.from(JSON.stringify(nodes)));
    fakeClient.emit("message", "home/lora/portail", Buffer.from(JSON.stringify({ rssi: -90 })));
    fakeClient.emit("message", "home/lora/portail/availability", Buffer.from("online"));

    expect(deviceManager.upsertFromDiscovery).toHaveBeenCalledWith("lora2mqtt", "lora2mqtt", expect.anything());
    expect(deviceManager.removeStaleDevices).toHaveBeenCalledWith("lora2mqtt", expect.anything());
    expect(deviceManager.updateDeviceData).toHaveBeenCalledWith("lora2mqtt", "portail", { rssi: -90 });
    expect(deviceManager.updateDeviceStatus).toHaveBeenCalledWith("lora2mqtt", "portail", "online");
  });
});
