#!/usr/bin/env bash
set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

usage() {
    cat <<'EOF'
Usage: prepare-image.sh <hostname> [options]

Clone the base Raspberry Pi OS Lite arm64 image and bake headless Wi-Fi,
key-only SSH auth (password login disabled), and SC16IS752 SPI dual-UART overlay configuration into bootfs.

Options:
  --ssid NAME         Wi-Fi SSID (default: SETUP-E16E)
  --country CODE      Wi-Fi regulatory domain (default: US)
  --wifi-file PATH    File containing Wi-Fi password (default: demo/pi/wifi.txt)
  --ssh-key PATH      SSH public key to authorize (default: ~/.ssh/id_ed25519.pub, or ~/.ssh/id_rsa.pub)
  --user NAME         Login username (default: pi)
  --pass PASS         Local console fallback password (default: pi; SSH password login disabled)
  --int-pin GPIO      SC16IS752 IRQ BCM GPIO pin (default: 24)
  --xtal HZ           SC16IS752 crystal frequency in Hz (default: 1843200)
  --base-img PATH     Base decompressed .img (default: demo/pi/images/raspios-lite-arm64.img)
  --out-img PATH      Output .img path (default: demo/pi/images/<hostname>.img)
  --keep-mounted      Leave bootfs mounted after configuring (prints disk node)
  -h, --help          Show this help
EOF
    exit 2
}

if [ "$#" -lt 1 ]; then
    usage
fi

case "$1" in
    -h|--help)
        usage
        ;;
esac

hostname_val=$1
shift

ssid="SETUP-E16E"
country="US"
wifi_file="$script_dir/wifi.txt"
ssh_key_file=""
if [ -s "$HOME/.ssh/id_ed25519.pub" ]; then
    ssh_key_file="$HOME/.ssh/id_ed25519.pub"
elif [ -s "$HOME/.ssh/id_rsa.pub" ]; then
    ssh_key_file="$HOME/.ssh/id_rsa.pub"
fi
pi_user="pi"
pi_pass="pi"
int_pin="24"
xtal="1843200"
base_img="$script_dir/images/raspios-lite-arm64.img"
out_img=""
keep_mounted=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --ssid) ssid=$2; shift 2 ;;
        --country) country=$2; shift 2 ;;
        --wifi-file) wifi_file=$2; shift 2 ;;
        --ssh-key) ssh_key_file=$2; shift 2 ;;
        --user) pi_user=$2; shift 2 ;;
        --pass) pi_pass=$2; shift 2 ;;
        --int-pin) int_pin=$2; shift 2 ;;
        --xtal) xtal=$2; shift 2 ;;
        --base-img) base_img=$2; shift 2 ;;
        --out-img) out_img=$2; shift 2 ;;
        --keep-mounted) keep_mounted=1; shift ;;
        -h|--help) usage ;;
        *) echo "Unknown option: $1" >&2; usage ;;
    esac
done

if [ -z "$out_img" ]; then
    out_img="$script_dir/images/${hostname_val}.img"
fi

if [ ! -f "$base_img" ]; then
    echo "Base image not found: $base_img" >&2
    exit 1
fi

if [ ! -s "$wifi_file" ]; then
    echo "Wi-Fi password file missing or empty: $wifi_file" >&2
    exit 1
fi

if [ -z "$ssh_key_file" ] || [ ! -s "$ssh_key_file" ]; then
    echo "SSH public key file missing or empty (pass --ssh-key PATH; checked ~/.ssh/id_ed25519.pub and ~/.ssh/id_rsa.pub): ${ssh_key_file:-<none>}" >&2
    exit 1
fi

openssl_bin=$(command -v /opt/homebrew/bin/openssl || command -v openssl || true)
if [ -z "$openssl_bin" ]; then
    echo "openssl not found" >&2
    exit 1
fi

pass_hash=$("$openssl_bin" passwd -6 -stdin <<<"$pi_pass")

mkdir -p "$(dirname -- "$out_img")"
rm -f "$out_img"
cp -c "$base_img" "$out_img" 2>/dev/null || cp "$base_img" "$out_img"

attached_disk=""
cleanup() {
    if [ -n "$attached_disk" ] && [ "$keep_mounted" -eq 0 ]; then
        hdiutil detach "$attached_disk" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

attach_out=$(hdiutil attach -imagekey diskimage-class=CRawDiskImage -nomount "$out_img")
attached_disk=$(printf '%s\n' "$attach_out" | awk '/\/dev\/disk[0-9]+/ { print $1; exit }')
boot_part=$(printf '%s\n' "$attach_out" | awk '/Windows_FAT_32/ { print $1; exit }')

if [ -z "$attached_disk" ] || [ -z "$boot_part" ]; then
    echo "Failed to attach/locate bootfs partition in $out_img" >&2
    printf '%s\n' "$attach_out" >&2
    exit 1
fi

diskutil mount "$boot_part" >/dev/null
mount_point=$(diskutil info "$boot_part" | awk -F': *' '/Mount Point:/ { print $2; exit }')

if [ -z "$mount_point" ] || [ ! -d "$mount_point" ]; then
    echo "Failed to determine mount point for $boot_part" >&2
    exit 1
fi

export MNT="$mount_point"
export CFG_HOSTNAME="$hostname_val"
export CFG_SSID="$ssid"
export CFG_COUNTRY="$country"
export CFG_WIFI_FILE="$wifi_file"
export CFG_SSH_KEY_FILE="$ssh_key_file"
export CFG_USER="$pi_user"
export CFG_PASS_HASH="$pass_hash"
export CFG_INT_PIN="$int_pin"
export CFG_XTAL="$xtal"

python3 - <<'PY'
import json
import os
from pathlib import Path

mnt = Path(os.environ["MNT"])
hostname = os.environ["CFG_HOSTNAME"]
ssid = os.environ["CFG_SSID"]
country = os.environ["CFG_COUNTRY"]
wifi_file = Path(os.environ["CFG_WIFI_FILE"])
ssh_key_file = Path(os.environ["CFG_SSH_KEY_FILE"])
pi_user = os.environ["CFG_USER"]
pass_hash = os.environ["CFG_PASS_HASH"]
int_pin = os.environ["CFG_INT_PIN"]
xtal = os.environ["CFG_XTAL"]

wifi_pass = wifi_file.read_text(encoding="utf-8").rstrip("\r\n")
if not wifi_pass:
    raise SystemExit("Wi-Fi password file is empty after stripping newline")
ssh_pubkey = ssh_key_file.read_text(encoding="utf-8").strip()
if not ssh_pubkey or "\n" in ssh_pubkey:
    raise SystemExit(f"SSH public key file must contain a single non-empty key line: {ssh_key_file}")

# 1. Update config.txt under [all]
config_path = mnt / "config.txt"
config_text = config_path.read_text(encoding="utf-8")

overlay_dir = mnt / "overlays"
if (overlay_dir / "sc16is75x-spi.dtbo").exists():
    overlay_line = f"dtoverlay=sc16is75x-spi,sc16is752,spi0-0,int_pin={int_pin},xtal={xtal}"
elif (overlay_dir / "sc16is752-spi0.dtbo").exists():
    overlay_line = f"dtoverlay=sc16is752-spi0,int_pin={int_pin},xtal={xtal}"
else:
    raise SystemExit("Neither sc16is75x-spi.dtbo nor sc16is752-spi0.dtbo found in overlays/")

lines = config_text.splitlines()
gpio_prefix = f"gpio={int_pin}="
drop_exact = {
    "dtparam=audio=on",
    "dtparam=audio=off",
    "camera_auto_detect=1",
    "camera_auto_detect=0",
    "display_auto_detect=1",
    "display_auto_detect=0",
    "dtoverlay=vc4-kms-v3d",
    "max_framebuffers=2",
    "dtoverlay=disable-bt",
    "dtparam=spi=on",
    "# MonsterXt SC16IS752 (CJMCU-752) dual UART on SPI0 CE0",
    "# MonsterXt headless Pi Zero 2 W tuning + SC16IS752 (CJMCU-752) on SPI0 CE0",
}
filtered = [
    ln for ln in lines
    if ln.strip() not in drop_exact
    and not ln.strip().startswith("gpu_mem=")
    and not ln.strip().startswith(gpio_prefix)
    and not ln.strip().startswith("dtoverlay=sc16is75")
]

last_section = None
for ln in filtered:
    s = ln.strip()
    if s.startswith("[") and s.endswith("]"):
        last_section = s.lower()

if last_section != "[all]":
    filtered.append("")
    filtered.append("[all]")

filtered.extend([
    "# MonsterXt headless Pi Zero 2 W tuning + SC16IS752 (CJMCU-752) on SPI0 CE0",
    "camera_auto_detect=0",
    "display_auto_detect=0",
    "dtparam=audio=off",
    "gpu_mem=16",
    "dtoverlay=disable-bt",
    "dtparam=spi=on",
    f"gpio={int_pin}=ip,pu",
    overlay_line,
])
config_path.write_text("\n".join(filtered) + "\n", encoding="utf-8")

# 2. Configure cloud-init if present (Raspberry Pi OS Trixie+), else Bookworm fallback
user_data_path = mnt / "user-data"
network_cfg_path = mnt / "network-config"
meta_data_path = mnt / "meta-data"

if user_data_path.exists() and network_cfg_path.exists():
    firstboot_lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "",
        "if ! grep -qE '^[^#]*[[:space:]]/var/log[[:space:]]' /etc/fstab; then",
        r"  printf '\ntmpfs /var/log tmpfs defaults,noatime,nosuid,nodev,noexec,mode=0755,size=32M 0 0\n' >> /etc/fstab",
        "fi",
        "",
        "python3 - <<'PY'",
        "from pathlib import Path",
        'fstab = Path("/etc/fstab")',
        "out = []",
        "for line in fstab.read_text().splitlines():",
        "    parts = line.split()",
        '    if len(parts) >= 4 and not line.lstrip().startswith("#") and parts[1] == "/" and parts[2] == "ext4":',
        '        opts = [o for o in parts[3].split(",") if not o.startswith("commit=")]',
        '        opts.append("commit=60")',
        '        parts[3] = ",".join(opts)',
        '        out.append(" ".join(parts))',
        "    else:",
        "        out.append(line)",
        'fstab.write_text("\\n".join(out) + "\\n")',
        "PY",
        "",
        "rm -rf /var/log/journal",
        "systemctl enable monsterxt-cpu-performance.service || true",
        "",
        "for unit in \\",
        "  apt-daily.timer \\",
        "  apt-daily-upgrade.timer \\",
        "  man-db.timer \\",
        "  dpkg-db-backup.timer \\",
        "  e2scrub_all.timer \\",
        "  fstrim.timer \\",
        "  bluetooth.service \\",
        "  hciuart.service \\",
        "  ModemManager.service \\",
        "  triggerhappy.service \\",
        "  triggerhappy.socket; do",
        '  systemctl disable --now "$unit" 2>/dev/null || true',
        '  systemctl mask "$unit" 2>/dev/null || true',
        "done",
    ]
    indented_firstboot = ["      " + ln if ln else "" for ln in firstboot_lines]

    user_data = "\n".join([
        "#cloud-config",
        f"hostname: {json.dumps(hostname)}",
        "manage_etc_hosts: true",
        "users:",
        f"  - name: {json.dumps(pi_user)}",
        "    groups: [users, adm, dialout, audio, netdev, video, plugdev, cdrom, games, input, gpio, spi, i2c, render, sudo]",
        "    shell: /bin/bash",
        '    sudo: "ALL=(ALL) NOPASSWD:ALL"',
        "    lock_passwd: false",
        f"    passwd: {json.dumps(pass_hash)}",
        "    ssh_authorized_keys:",
        f"      - {json.dumps(ssh_pubkey)}",
        "enable_ssh: true",
        "ssh_pwauth: false",
        "write_files:",
        "  - path: /etc/ssh/sshd_config.d/10-monsterxt-key-only.conf",
        '    permissions: "0644"',
        "    content: |",
        "      PasswordAuthentication no",
        "      KbdInteractiveAuthentication no",
        "      PubkeyAuthentication yes",
        "  - path: /etc/systemd/journald.conf.d/50-monsterxt-volatile.conf",
        '    permissions: "0644"',
        "    content: |",
        "      [Journal]",
        "      Storage=volatile",
        "      RuntimeMaxUse=16M",
        "  - path: /etc/tmpfiles.d/monsterxt-var-log.conf",
        '    permissions: "0644"',
        "    content: |",
        "      d /var/log/apt 0755 root root -",
        "      d /var/log/private 0700 root root -",
        "  - path: /etc/rpi/swap.conf.d/50-monsterxt-zram-only.conf",
        '    permissions: "0644"',
        "    content: |",
        "      [Main]",
        "      Mechanism=zram",
        "  - path: /etc/NetworkManager/conf.d/50-monsterxt-wifi-powersave-off.conf",
        '    permissions: "0644"',
        "    content: |",
        "      [connection]",
        "      wifi.powersave = 2",
        "  - path: /etc/systemd/system/monsterxt-cpu-performance.service",
        '    permissions: "0644"',
        "    content: |",
        "      [Unit]",
        "      Description=Lock CPU scaling governor to performance",
        "      After=multi-user.target",
        "",
        "      [Service]",
        "      Type=oneshot",
        "      ExecStart=/bin/sh -c 'for g in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do [ -w \"$g\" ] && echo performance > \"$g\"; done; true'",
        "",
        "      [Install]",
        "      WantedBy=multi-user.target",
        "  - path: /usr/local/sbin/monsterxt-firstboot.sh",
        '    permissions: "0755"',
        "    content: |",
        *indented_firstboot,
        "runcmd:",
        "  - [ /usr/local/sbin/monsterxt-firstboot.sh ]",
        "power_state:",
        "  mode: reboot",
        '  message: "Applying MonsterXt first-boot tuning"',
        "  timeout: 30",
        "",
    ])
    user_data_path.write_text(user_data, encoding="utf-8")

    network_cfg = "\n".join([
        "network:",
        "  version: 2",
        "  wifis:",
        "    wlan0:",
        "      dhcp4: true",
        "      optional: true",
        f"      regulatory-domain: {json.dumps(country)}",
        "      access-points:",
        f"        {json.dumps(ssid)}:",
        f"          password: {json.dumps(wifi_pass)}",
        "",
    ])
    network_cfg_path.write_text(network_cfg, encoding="utf-8")

    meta_data = "\n".join([
        "dsmode: local",
        f"instance_id: {hostname}-init",
        "",
    ])
    meta_data_path.write_text(meta_data, encoding="utf-8")
else:
    (mnt / "userconf.txt").write_text(f"{pi_user}:{pass_hash}\n", encoding="utf-8")

# Harmless fallback marker for SSH
(mnt / "ssh").write_text("", encoding="utf-8")
PY

if [ "$keep_mounted" -eq 1 ]; then
    echo "PREPARED_IMAGE=$out_img"
    echo "ATTACHED_DISK=$attached_disk"
    echo "MOUNT_POINT=$mount_point"
else
    hdiutil detach "$attached_disk" >/dev/null
    attached_disk=""
    echo "Prepared $out_img"
fi
