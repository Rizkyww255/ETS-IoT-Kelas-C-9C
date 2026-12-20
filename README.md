# ETS-IoT-Kelas-C-9C (Platform IoT E-Nose Kelas 5C)

Repositori ini berisi implementasi platform IoT **E-Nose Dashboard** beserta backend dan dokumentasi pengujian untuk tugas **Kelas 5C — Kelompok 9C**.

## Identitas
- **Nama:** Rizky Wahyu Putra Wicaksana
- **NRP:** 2042241049
- **Kelas:** 5C
- **Kelompok:** 9C

## Deskripsi Proyek
Sistem pemantauan dan manajemen perangkat IoT (E-Nose) berbasis web dengan arsitektur:
- **Backend & Cloud:** Rust backend yang di-deploy ke Azure Container Apps (`enose-5c-backend`), terintegrasi dengan **Azure Cosmos DB** untuk penyimpanan telemetri (`telemetry`, partition key `/device_id`) dan **EMQX Cloud** sebagai broker MQTT.
- **OTA (Over-The-Air) Update:** Mekanisme pembaruan firmware otomatis melalui topik MQTT `ota/offer` dan `ota/chunk` (2048 byte).
- **Dashboard Web:** Antarmuka monitoring berbasis Node.js/JavaScript untuk memantau status perangkat, hasil inferensi gas, dan kampanye OTA.

## Struktur Repositori
```text
ETS-IoT-Kelas-C-9C/
├── enose-dashboard-last/
│   ├── backend/        # Layanan backend (Rust) & konfigurasi database/MQTT
│   ├── runtime/        # Skrip runtime dan utilitas server
│   ├── kelas-a/        # Integrasi/modul terkait
│   ├── examples/       # Contoh data atau konfigurasi
│   ├── tests/          # Pengujian sistem
│   ├── app.js          # Logika utama dashboard
│   ├── ota.js          # Manajemen pembaruan firmware OTA
│   ├── data.js         # Pengolahan data telemetri
│   ├── platform5c.js   # Konfigurasi spesifik platform kelas 5C
│   ├── firmware.mjs    # Modul pengelolaan firmware
│   ├── serve.mjs       # Server lokal
│   ├── Dockerfile      # Konfigurasi container untuk deployment
│   └── package.json    # Daftar dependensi Node.js
└── README.md
