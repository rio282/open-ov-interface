#include <Arduino.h>

#include "WifiCredentials.h"
#include "DepartureClient.h"

DepartureClient departureClient;

#define BAUD_RATE 115200

void updateDisplay() {
  // TODO: adapt once we have the epaper display

  Serial.println();
  Serial.println("================================");
  Serial.println("       OVAPI DEPARTURES");
  Serial.println("================================");

  Serial.print("Realtime: ");
  Serial.println(departureClient.isRealtimeAvailable() ? "AVAILABLE" : "UNAVAILABLE");

  const Departure* next = departureClient.getNextThree();
  int count = departureClient.getDepartureCount();

  if (count == 0) {
    Serial.println("No upcoming departures.");
    return;
  }

  for (int i = 0; i < count; i++) {
    const Departure& d = next[i];

    Serial.println();

    Serial.print(i + 1);
    Serial.print(". ");
    Serial.println(d.destination);

    if (d.cancelled) {
      Serial.println("   CANCELLED");
      continue;
    }

    Serial.print("   Scheduled: ");
    Serial.println(departureClient.formatTime(d.scheduledEpoch));
    Serial.print("   Expected: ");
    Serial.println(departureClient.formatTime(d.getDisplayEpoch()));
    Serial.print("   In: ");
    Serial.print(departureClient.minutesUntil(d.getDisplayEpoch()));

    Serial.println(" min");

    if (d.realtime && d.hasDelay) {

      if (d.delaySeconds > 0) {
        Serial.print("   DELAY: +");
        Serial.print(d.getDelayMinutes());
        Serial.println(" min");
      } else if (d.delaySeconds < 0) {
        Serial.print("   EARLY: ");
        Serial.print(abs(d.getDelayMinutes()));
        Serial.println(" min");
      } else {
        Serial.println("   ON TIME");
      }

    } else {
      Serial.println("   SCHEDULED");
    }
  }

  Serial.println();
  Serial.println("================================");
}

void setup() {
  Serial.begin(BAUD_RATE);
  delay(1000);

  Serial.println();
  Serial.println("Starting OVapi display...");

  departureClient.begin();

  // initial departure fetch
  if (departureClient.fetch()) updateDisplay();
}

void loop() {
  static unsigned long lastFetch = 0;
  unsigned long now = millis();
  if (now - lastFetch >= FETCH_INTERVAL_MS) {
    lastFetch = now;
    if (departureClient.fetch()) updateDisplay();
  }

  delay(33);
}
