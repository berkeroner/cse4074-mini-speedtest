# CSE4074 — Mini-Speedtest (Distributed Network Performance Measurement System)

Ortak protokol ve arayüz tasarımı için [ortak-protokol-tasarimi.pdf](./ortak-protokol-tasarimi.pdf) dosyasına bakabilirsiniz.

## İş Bölümü & Branch Yapısı
- `main`: Birleştirilmiş, çalışır durumdaki ana kod
- `part-a` (Kişi A): Directory Server, Measurement Server TCP, Upload/Download, Framing
- `part-b` (Kişi B): Measurement Server UDP, Loss/Delay simülasyonu, Client UDP & Paralel CLI
