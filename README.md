# Restaurant & Cafe Booking Backend (Render Deploy Bundle)

1. Push everything inside this folder (`deploy/render-restaurant-backend/`) to a new GitHub repository.
2. Go to [render.com](https://render.com) -> **New +** -> **Web Service** (or **Blueprint** to auto-read `render.yaml`).
3. Verify settings:
   - **Runtime:** Python 3
   - **Build Command:** `pip install -r requirements.txt`
   - **Start Command:** `uvicorn execution.restaurant_backend.app:app --host 0.0.0.0 --port $PORT`
   - **Environment Variable:** `RESTAURANT_ADMIN_PIN` (default `4180` — change to your private PIN)
   - *(Optional Persistent Storage)* Attach a Render Disk mounted at `/var/data` and set `RESTAURANT_DB_PATH=/var/data/restaurant_reservations.db` so bookings survive redeploys.
4. Once live, copy your Render URL (e.g. `https://sora-kitchen-backend.onrender.com`) and:
   - Paste it into **Backend Server Connection** on your Netlify Admin Portal (`web/demos/restaurant-admin/index.html`).
   - Add `<script>window.VENUE_API_BASE = "https://your-render-url.onrender.com";</script>` before `<script src="app.js" defer></script>` in your Netlify customer site (`web/demos/restaurant-cafe-photos/index.html`).
