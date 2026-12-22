# Running on a shared Raspberry Pi

Use a 64-bit system with at least 4 GB of free storage, preferably an SSD. Not yet tried on a real Pi: the
service file was checked with systemd 255 on Ubuntu, and all measurements are from a PC.

## Install

Build on the Pi in this folder. `-j2` leaves room for other programs; expect it to take a while.

```console
cargo build --release -j2
sudo useradd --system open-ov
sudo mkdir -p /opt/open-ov-interface/data
sudo cp target/release/rust-api /opt/open-ov-interface/
sudo chown open-ov /opt/open-ov-interface/data
```

Build the first database at low priority. Press Ctrl+C when it says `listening`:

```console
cd /opt/open-ov-interface
sudo -u open-ov env OVAPI_DATA_DIR=data BUILD_MODE=safe nice -n 19 ./rust-api --build
```

Then, from this folder again, install the service:

```console
sudo cp deploy/open-ov-interface.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now open-ov-interface
journalctl -u open-ov-interface -f
```

Put your settings in `/opt/open-ov-interface/.env`, readable by the user `open-ov`.

## What limits it

The service gives way to other programs, uses at most one core, and is restarted if it passes 400 MB. The
memory limits only work if `cat /sys/fs/cgroup/cgroup.controllers` lists `memory`. If it does not, add
`cgroup_enable=memory` to the line in `/boot/firmware/cmdline.txt` and reboot. The other limits work regardless.

## Sparing the SD card

A refresh writes about 2.5 GB: 0.2 GB download, 1.6 GB database and the rest temporary. To refresh twice a week:

```console
OVAPI_TIMETABLE_REFRESH="mon,thu 04:00"
```

The quotes are needed. In between, live updates can be missing for trips that OVapi has renumbered.
Hibernating (see the README) stops everything except waiting for `wake`.
