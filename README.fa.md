<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg">
    <img src="assets/banner-light.svg" width="1120" alt="Papilio Redis">
  </picture>
  <h1>Papilio Redis</h1>
</div>

[English](README.md) · [راهنما](docs/README.md) · [معماری](ARCHITECTURE.md) · [مشارکت](CONTRIBUTING.md) · [امنیت](SECURITY.md) · [MIT](LICENSE)

کار با Redis و Valkey، ذخیره‌سازی نوع‌دار و الگوریتم‌های اتمیک سمت سرور.

کلاینت را در طول پردازش باز نگه دارید. خروجی متنی یا بایتی را هنگام اتصال انتخاب کنید و در پایان استخر اتصال را ببندید.

## نصب از کد محلی

پایتون >=3.11 · دستور را از ریشهٔ مخزن در یک محیط مجازی اجرا کنید.

```sh
python -m pip install .
```

## نمونه

```python
from papilio_redis import Client

async def read_title(url: str, key: str):
    async with Client.from_url(url, decode_responses=True) as db:
        return await db.get(key)
```

## امکانات اختیاری

`dishka`, `models`

نمونهٔ نصب

```sh
python -m pip install ".[dishka]"
```

## بسته‌های مرتبط

[`papilio-cache`](https://github.com/PapilioAPI/papilio-cache) · [`papilio-taskiq`](https://github.com/PapilioAPI/papilio-taskiq) · [همهٔ بسته‌های Papilio](https://github.com/PapilioAPI/papilio/blob/main/README.fa.md#ابزارهای-اکوسیستم)

[راهنمای استفاده و تنظیمات](docs/README.md) · [GitHub Issues](https://github.com/PapilioAPI/papilio-redis/issues)
