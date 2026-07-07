const express = require('express');
const path = require('path');
const mysql = require('mysql2/promise');
// Panggil fungsi Kafka
const { initKafka, sendMessage } = require('./config/kafka'); // Sesuaikan path foldernya!

const app = express();
const http = require('http');
const { Server } = require('socket.io');

const server = http.createServer(app);
const io = new Server(server);
global.io = io; // Jadikan global biar bisa dipanggil dari blok kode mana aja
// ==========================================
// MENARA SINYAL SOCKET.IO (JALUR FRONTEND)
// ==========================================
io.on('connection', (socket) => {
    // Ketika ada browser yang ngirim sinyal 'trigger_notif'
    socket.on('trigger_notif_global', (data) => {
        // Pantulkan sinyalnya ke SEMUA browser lain yang lagi buka aplikasi
        socket.broadcast.emit('notif_realtime', data);
    });
});
const PORT = 3000;

const pool = mysql.createPool({
    host: 'mysql-master',
    user: 'root',
    password: 'rootpassword',
    database: 'stayprime_db',
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0
});

app.use(express.json());
app.use(express.urlencoded({ extended: true })); 
app.set('view engine', 'ejs');
app.set('views', path.join(__dirname, 'frontend', 'views'));

app.get('/', (req, res) => { res.send("StayPrime API Port 3000"); });
app.get('/login', (req, res) => { res.render('login', { error: null }); });

app.post('/login', async (req, res) => {
    const { stafId, password } = req.body;
    try {
        // PERBAIKAN: Sekarang query ngecek Staf_ID dan Password yang diketik!
        const [rows] = await pool.query("SELECT Staf_ID, Nama, Peran FROM staff WHERE Staf_ID = ? AND Password = ? AND Status = 'AKTIF'", [stafId, password]);
        
        if (rows.length > 0) { 
            res.redirect(`/dashboard?stafId=${rows[0].Staf_ID}`); 
        } else { 
            res.render('login', { error: 'ID Staf atau Password salah / Akun tidak aktif!' }); 
        }
    } catch (err) { 
        res.render('login', { error: 'Error Database: ' + err.message }); 
    }
});

// ROUTE BARU: Untuk nambah staf dari modal Login
app.post('/add_staff', async (req, res) => {
    const { masterKey, stafId, nama, peran, password } = req.body;
    
    // KUNCI RAHASIA: Cuma yang tau kode ini yang bisa nambah staf. (Bisa lu ganti sesuka hati)
    if (masterKey !== 'ADMINSTAYPRIME') {
        return res.status(403).json({ error: 'Master Key Salah! Anda bukan Admin.' });
    }

    try {
        await pool.query("INSERT INTO staff (Staf_ID, Nama, Peran, Password, Status) VALUES (?, ?, ?, ?, 'AKTIF')", [stafId, nama, peran, password]);
        global.io.emit('notif_realtime', {
            judul: 'Info Sistem',
            pesan: `Staf baru ${nama} (${peran}) telah ditambahkan!`,
            ikon: 'info'
        });

        res.status(200).json({ message: 'Staf baru berhasil didaftarkan! Silakan login.' });
    } catch (err) {
        console.error(err);
        res.status(500).json({ error: 'Gagal menambah staf. Pastikan ID belum digunakan.' });
    }
});

// ROUTE BARU: Estafet Status Layanan Dapur & Waiters
// ROUTE BARU: Estafet Status Layanan Dapur & Waiters
// ROUTE BARU: Estafet Status Layanan Dapur & Waiters (Auto-Load Balancing Ganda)
// ROUTE BARU: Estafet Status Layanan Dapur, Waiters, Spa, & Laundry (Auto-Load Balancing)
app.post('/update_service_status', async (req, res) => {
    const { serviceId, newStatus, stafId } = req.body;
    try {
        if (newStatus === 'PROSES') {
            // KOKI
            const [availableKokis] = await pool.query(`SELECT s.Staf_ID, COUNT(srv.ServiceID) as beban_kerja FROM staff s LEFT JOIN services srv ON s.Staf_ID = srv.Penerima_Pesanan AND srv.Status = 'PROSES' WHERE s.Peran = 'KOKI' AND s.Status = 'AKTIF' GROUP BY s.Staf_ID ORDER BY beban_kerja ASC LIMIT 1`);
            if (availableKokis.length === 0) return res.status(400).json({ error: 'Tidak ada Koki yang aktif!' });
            await pool.query("UPDATE services SET Status = ?, Penerima_Pesanan = ? WHERE ServiceID = ?", [newStatus, availableKokis[0].Staf_ID, serviceId]);

        } else if (newStatus === 'DIANTAR') {
            // WAITERS
            const [availableWaiters] = await pool.query(`SELECT s.Staf_ID, COUNT(srv.ServiceID) as beban_kerja FROM staff s LEFT JOIN services srv ON s.Staf_ID = srv.Pengantar_Pesanan AND srv.Status = 'DIANTAR' WHERE s.Peran = 'WAITERS' AND s.Status = 'AKTIF' GROUP BY s.Staf_ID ORDER BY beban_kerja ASC LIMIT 1`);
            if (availableWaiters.length === 0) return res.status(400).json({ error: 'Tidak ada Waiters yang aktif!' });
            await pool.query("UPDATE services SET Status = ?, Pengantar_Pesanan = ? WHERE ServiceID = ?", [newStatus, availableWaiters[0].Staf_ID, serviceId]);

        } else if (newStatus === 'SERVED') {
            await pool.query("UPDATE services SET Status = ? WHERE ServiceID = ?", [newStatus, serviceId]);

        } else if (newStatus === 'PROSES_SPA') {
            // SPA & PIJAT
            const [availableTerapis] = await pool.query(`SELECT s.Staf_ID, COUNT(srv.ServiceID) as beban_kerja FROM staff s LEFT JOIN services srv ON s.Staf_ID = srv.Penerima_Pesanan AND srv.Status = 'PROSES_SPA' WHERE s.Peran = 'TERAPIS' AND s.Status = 'AKTIF' GROUP BY s.Staf_ID ORDER BY beban_kerja ASC LIMIT 1`);
            if (availableTerapis.length === 0) return res.status(400).json({ error: 'Tidak ada Terapis yang aktif!' });
            await pool.query("UPDATE services SET Status = ?, Penerima_Pesanan = ? WHERE ServiceID = ?", [newStatus, availableTerapis[0].Staf_ID, serviceId]);

        } else if (newStatus === 'SERVED_SPA') {
            await pool.query("UPDATE services SET Status = ? WHERE ServiceID = ?", [newStatus, serviceId]);

        } else if (newStatus === 'PROSES_LAUNDRY') {
            // FITUR BARU: LAUNDRY / HOUSEKEEPING
            const [availableHK] = await pool.query(`SELECT s.Staf_ID, COUNT(srv.ServiceID) as beban_kerja FROM staff s LEFT JOIN services srv ON s.Staf_ID = srv.Penerima_Pesanan AND srv.Status = 'PROSES_LAUNDRY' WHERE s.Peran IN ('HOUSEKEEPING', 'LAUNDRY') AND s.Status = 'AKTIF' GROUP BY s.Staf_ID ORDER BY beban_kerja ASC LIMIT 1`);
            if (availableHK.length === 0) return res.status(400).json({ error: 'Tidak ada petugas HK/Laundry yang aktif!' });
            await pool.query("UPDATE services SET Status = ?, Penerima_Pesanan = ? WHERE ServiceID = ?", [newStatus, availableHK[0].Staf_ID, serviceId]);

        } else if (newStatus === 'SERVED_LAUNDRY') {
            await pool.query("UPDATE services SET Status = ? WHERE ServiceID = ?", [newStatus, serviceId]);
        }


        // TAMBAHKAN KODE INI: Laporan Audit Log ke Kafka
        await sendMessage('layanan', { serviceId, newStatus, stafId, action: 'UPDATE_STATUS_LAYANAN', timestamp: new Date() });

        // Tembakan Walkie-Talkie
        global.io.emit('notif_realtime', { judul: 'Update Sistem', pesan: `Layanan #${serviceId} pindah status: ${newStatus}`, ikon: 'info', autoRefresh: true });
        res.status(200).json({ message: 'Status berhasil diupdate' });
        
    } catch (err) { 
        res.status(500).json({ error: err.message }); 
    }
});



// ROUTE BARU: Khusus Pesanan Resto (Bisa Kamar / Walk-in Meja)
app.post('/pesan_resto', async (req, res) => {
    const { resId, nomorMeja, namaLayanan, harga, staffId } = req.body;
    try {
        const targetResId = resId ? resId : null;
        const targetMeja = nomorMeja ? nomorMeja : null;

        await pool.query(
            "INSERT INTO services (ResID, Nomor_Meja, Nama_Layanan, Harga, Status, Staf_ID) VALUES (?, ?, ?, ?, 'PENDING', ?)",
            [targetResId, targetMeja, namaLayanan, harga, staffId]
        );

        // TAMBAHKAN KODE INI:
        await sendMessage('layanan', { targetResId, targetMeja, namaLayanan, action: 'PESAN_RESTO_WALKIN', timestamp: new Date() });

        global.io.emit('notif_realtime', { judul: 'Pesanan F&B Baru!', pesan: targetMeja ? `Pesanan Meja ${targetMeja} masuk!` : `Pesanan Kamar masuk!`, ikon: 'success', autoRefresh: true });
        res.status(200).json({ message: 'Pesanan dikirim ke Dapur!' });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// ROUTE BARU: Bayar Langsung untuk Tamu Walk-in (Tanpa masuk tagihan kamar)
app.post('/bayar_resto_langsung', async (req, res) => {
    const { serviceId, namaLayanan, harga } = req.body;
    try {
        await pool.query("UPDATE services SET Status = 'COMPLETED' WHERE ServiceID = ?", [serviceId]);
        await pool.query("INSERT INTO invoices (ResID, ServiceID, Tipe_Transaksi, Deskripsi, Total, Dibayar, Status, Waktu_Bayar) VALUES (NULL, ?, 'LAYANAN', ?, ?, ?, 'PAID', NOW())", [serviceId, `Walk-in: ${namaLayanan}`, harga, harga]);
        res.status(200).json({ message: 'Pembayaran Meja Selesai!' });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// ROUTE BARU: Auto-Load Balancing Housekeeping (Bagi tugas adil)
app.post('/auto_assign_hk', async (req, res) => {
    const { roomId } = req.body;
    try {
        // Cari Housekeeping yang bebannya paling sedikit / paling nganggur
        const [availableHK] = await pool.query(`
            SELECT s.Staf_ID, COUNT(r.RoomID) as beban_kerja 
            FROM staff s 
            LEFT JOIN rooms r ON s.Staf_ID = r.Petugas_HK AND r.Status IN ('DIRTY', 'CLEANING') 
            WHERE s.Peran = 'HOUSEKEEPING' AND s.Status = 'AKTIF' 
            GROUP BY s.Staf_ID 
            ORDER BY beban_kerja ASC 
            LIMIT 1
        `);

        if (availableHK.length > 0) {
            await pool.query("UPDATE rooms SET Petugas_HK = ? WHERE RoomID = ?", [availableHK[0].Staf_ID, roomId]);
        }
        res.status(200).json({ message: 'Tugas HK Berhasil Dibagi' });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.get('/dashboard', async (req, res) => {
    const stafId = req.query.stafId;
    if (!stafId) return res.redirect('/login'); 

    try {
        const [stafRows] = await pool.query("SELECT * FROM staff WHERE Staf_ID = ?", [stafId]);
        
        // Proteksi kalau sesi staf tiba-tiba hilang
        if (stafRows.length === 0) return res.redirect('/login');

        const [rooms] = await pool.query("SELECT * FROM rooms");
        
        // FITUR BARU 5: Ngitung total riwayat tamu untuk dropdown
        const [guests] = await pool.query(`
            SELECT g.*, (SELECT COUNT(*) FROM reservations r WHERE r.GuestID = g.GuestID) AS TotalMenginap 
            FROM guests g
        `); 
        
        const [serviceMenu] = await pool.query("SELECT * FROM service_menu"); 
        
        const [invoices] = await pool.query(`
            SELECT i.InvoiceID, i.ResID, i.ServiceID, i.Tipe_Transaksi, i.Deskripsi, i.Total, i.Dibayar, i.Status, 
                   i.Waktu_Dibuat, i.Waktu_Bayar, res.RoomID, g.Nama_Tamu,
                   sm.kategori
            FROM invoices i
            LEFT JOIN reservations res ON i.ResID = res.ResID
            LEFT JOIN guests g ON res.GuestID = g.GuestID
            LEFT JOIN services s ON i.ServiceID = s.ServiceID
            LEFT JOIN service_menu sm ON s.Nama_Layanan = sm.nama_layanan
            ORDER BY i.InvoiceID DESC LIMIT 100
        `);

        let totalPendapatan = 0;
        invoices.forEach(inv => { totalPendapatan += Number(inv.Dibayar || 0); });
        
        // FITUR BARU 5: Tambahan TotalMenginap di tabel Front Desk
        const [reservations] = await pool.query(`
            SELECT res.ResID, res.GuestID, g.Nama_Tamu, res.RoomID, rm.Tipe, res.Status, res.Harga, 
                   res.Tgl_Masuk, res.Tgl_Keluar, res.Waktu_CheckIn, res.Waktu_CheckOut,
                   inv.Total AS InvTotal, inv.Dibayar AS InvDibayar,
                   (SELECT COUNT(*) FROM reservations r2 WHERE r2.GuestID = res.GuestID) AS TotalMenginap
            FROM reservations res 
            JOIN guests g ON res.GuestID = g.GuestID 
            JOIN rooms rm ON res.RoomID = rm.RoomID
            LEFT JOIN (
                SELECT ResID, SUM(Total) AS Total, SUM(Dibayar) AS Dibayar 
                FROM invoices 
                WHERE Tipe_Transaksi = 'KAMAR' 
                GROUP BY ResID
            ) inv ON res.ResID = inv.ResID
            ORDER BY res.ResID DESC
        `);

        const [dirtyRoomsData] = await pool.query(`
            SELECT r.RoomID, r.Status, r.Petugas_HK, h.Nama AS Nama_HK, MAX(res.ResID) AS ResID 
            FROM rooms r 
            LEFT JOIN staff h ON r.Petugas_HK = h.Staf_ID
            LEFT JOIN reservations res ON r.RoomID = res.RoomID AND res.Status = 'CHECKED_OUT'
            WHERE r.Status IN ('DIRTY', 'CLEANING')
            GROUP BY r.RoomID, r.Status, r.Petugas_HK, h.Nama
        `);

        // PISAH DEPARTEMEN: Join tabel biar tahu kategori layanannya
        const [services] = await pool.query(`
            SELECT s.ServiceID, s.ResID, s.Nomor_Meja, s.Nama_Layanan, s.Harga, s.Status, s.Waktu_Pesan, r.RoomID, sm.kategori, 
                   s.Penerima_Pesanan, k.Nama AS Nama_Koki,
                   s.Pengantar_Pesanan, w.Nama AS Nama_Waiter
            FROM services s 
            LEFT JOIN reservations r ON s.ResID = r.ResID 
            LEFT JOIN service_menu sm ON s.Nama_Layanan = sm.nama_layanan
            LEFT JOIN staff k ON s.Penerima_Pesanan = k.Staf_ID
            LEFT JOIN staff w ON s.Pengantar_Pesanan = w.Staf_ID
            WHERE s.Status != 'COMPLETED'
            ORDER BY s.ServiceID DESC
        `);

        res.render('dashboard', { 
            staf: stafRows[0], rooms, reservations, services, dirtyRoomsData, guests, serviceMenu, invoices, totalPendapatan 
        });

    } catch (err) {
        console.error("Error Fetching:", err);
        // PERUBAHAN PENTING: Sekarang error aslinya bakal dikirim ke layar browser lu!
        res.send(`
            <div style="font-family: sans-serif; padding: 40px; text-align: center;">
                <h1 style="color: red;">🚨 System Error!</h1>
                <p>Terjadi kesalahan pada Database atau Query SQL:</p>
                <div style="background: #f8d7da; color: #721c24; padding: 20px; border-radius: 8px; display: inline-block; font-weight: bold;">
                    ${err.message}
                </div>
                <p style="margin-top: 20px;"><i>Copy pesan merah di atas dan kirim ke gw.</i></p>
            </div>
        `);
    }
});

// GANTI app.listen menjadi server.listen
server.listen(3000, async () => {
    await initKafka(); // WAJIB DIPANGGIL BIAR PRODUCER NYALA DI MAIN API!
    console.log("StayPrime UI & WebSockets berjalan di Port 3000");
});