#pragma once

#include <Arduino.h>
#include <WiFi.h>
#include <HTTPClient.h>
#include <ArduinoJson.h>
#include <time.h>

#include "WifiCredentials.h"

#define CONNECTION_TIMEOUT_MS 20000

struct Departure {

  String destination;

  long scheduledEpoch = 0;
  long expectedEpoch = 0;

  int delaySeconds = 0;

  bool hasExpectedTime = false;
  bool hasDelay = false;

  bool realtime = false;
  bool cancelled = false;

  String realtimeStatus;

  // returns the actual display time;
  // uses the scheduled time when no prediction exists.
  long getDisplayEpoch() const {
    return hasExpectedTime ? expectedEpoch : scheduledEpoch;
  }

  int getDelayMinutes() const {
    return delaySeconds / 60;
  }
};


class DepartureClient {

private:

  Departure departures[MAX_DEPARTURES];

  int departureCount = 0;

  bool realtimeAvailable = false;
  bool successfulFetch = false;

  String encodeURL(const char* input) {

    String encoded = "";

    const char* hex = "0123456789ABCDEF";

    while (*input) {

      unsigned char c = (unsigned char)*input++;

      // don't ask, just believe
      if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~') {
        encoded += (char)c;
      } else {
        encoded += '%';
        encoded += hex[c >> 4];
        encoded += hex[c & 0x0F];
      }
    }

    return encoded;
  }


  String buildRequestURL() {
    String url = String(API_BASE_URL);

    url += "/api/concise/departures?stop_id=";
    url += encodeURL(STOP_ID);

    url += "&direction_id=";
    url += String(DIRECTION_ID);

    return url;
  }


  bool connectWiFi() {
    if (WiFi.status() == WL_CONNECTED) return true;

    Serial.println("[DepartureClient] Connecting to WiFi...");

    WiFi.mode(WIFI_STA);
    WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

    unsigned long startTime = millis();
    while (WiFi.status() != WL_CONNECTED && millis() - startTime < CONNECTION_TIMEOUT_MS) {
      delay(500);
      Serial.print(".");
    }

    Serial.println();

    if (WiFi.status() == WL_CONNECTED) {
      Serial.println("[DepartureClient] WiFi connected.");
      Serial.print("[DepartureClient] IP: ");
      Serial.println(WiFi.localIP());
      return true;
    }

    Serial.println("[DepartureClient] WiFi connection failed.");
    return false;
  }


  bool parseResponse(JsonDocument& doc) {
    if (!doc["departures"].is<JsonArray>()) {
      Serial.println("[DepartureClient] Invalid response: missing departures.");
      return false;
    }

    JsonArray items = doc["departures"].as<JsonArray>();
    Departure newDepartures[MAX_DEPARTURES];

    int newCount = 0;
    bool newRealtimeAvailable = doc["realtime_available"] | false;

    for (JsonObject item : items) {
      if (newCount >= MAX_DEPARTURES) break;

      Departure& d = newDepartures[newCount];
      d.destination = item["destination"] | "Unknown";
      d.scheduledEpoch = item["scheduled_epoch"] | 0L;
      d.hasExpectedTime = !item["expected_epoch"].isNull();
      d.expectedEpoch = d.hasExpectedTime ? item["expected_epoch"].as<long>() : d.scheduledEpoch;

      d.hasDelay = !item["delay_seconds"].isNull();
      if (d.hasDelay) {
        d.delaySeconds = item["delay_seconds"].as<int>();
      }

      d.realtime = item["realtime"] | false;
      d.cancelled = item["cancelled"] | false;
      d.realtimeStatus = item["realtime_status"] | "unknown";

      newCount++;
    }

    // only update the live data after successful parsing
    for (int i = 0; i < newCount; i++) departures[i] = newDepartures[i];

    departureCount = newCount;
    realtimeAvailable = newRealtimeAvailable;
    successfulFetch = true;

    return true;
  }


public:

  bool begin() {
    Serial.println("[DepartureClient] Initialising...");

    Serial.print("[DepartureClient] Stop: ");
    Serial.println(STOP_ID);

    Serial.print("[DepartureClient] Direction: ");
    Serial.println(DIRECTION_ID);

    if (!connectWiFi()) return false;

    // Netherlands timezone: CET / CEST.
    configTzTime("CET-1CEST,M3.5.0/2,M10.5.0/3", "pool.ntp.org", "time.cloudflare.com");

    Serial.println("[DepartureClient] Initialised.");
    return true;
  }

  bool fetch() {
    if (!connectWiFi()) return false;

    String url = buildRequestURL();

    Serial.println("[DepartureClient] Fetching departures...");

    HTTPClient http;
    http.setConnectTimeout(5000);
    http.setTimeout(HTTP_TIMEOUT_MS);

    if (!http.begin(url)) {
      Serial.println("[DepartureClient] HTTP initialisation failed.");
      return false;
    }

    http.addHeader("Accept", "application/json");
    int httpCode = http.GET();
    if (httpCode != HTTP_CODE_OK) {
      Serial.print("[DepartureClient] HTTP error: ");
      Serial.println(httpCode);
      http.end();
      return false;
    }

    JsonDocument doc;
    DeserializationError error = deserializeJson(doc, http.getStream());
    http.end();

    if (error) {
      Serial.print("[DepartureClient] JSON error: ");
      Serial.println(error.c_str());
      return false;
    }

    if (!parseResponse(doc)) return false;

    Serial.print("[DepartureClient] Received ");
    Serial.print(departureCount);
    Serial.println(" departures.");

    return true;
  }

  const Departure* getNextThree() const {
    return departures;
  }

  int getDepartureCount() const {
    return departureCount;
  }

  bool isRealtimeAvailable() const {
    return realtimeAvailable;
  }

  bool hasSuccessfulFetch() const {
    return successfulFetch;
  }

  bool isConnected() const {
    return WiFi.status() == WL_CONNECTED;
  }

  // format unix timestamp as HH:MM
  String formatTime(long epoch) const {
    if (epoch <= 0) return "--:--";

    time_t timestamp = (time_t)epoch;
    struct tm timeInfo;

    if (!localtime_r(&timestamp, &timeInfo)) return "--:--";

    char buffer[8];
    strftime(buffer, sizeof(buffer), "%H:%M", &timeInfo);
    return String(buffer);
  }

  long minutesUntil(long epoch) const {
    if (epoch <= 0) return 0;
    time_t now = time(nullptr);
    return ((long)epoch - (long)now) / 60;
  }
};
