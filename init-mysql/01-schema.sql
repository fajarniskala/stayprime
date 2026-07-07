-- Membuat User untuk Replikasi (Agar Replica bisa membaca data dari Master)
CREATE USER 'replica_user'@'%' IDENTIFIED BY 'replica_password';
GRANT REPLICATION SLAVE ON *.* TO 'replica_user'@'%';
FLUSH PRIVILEGES;

-- 1. Entitas Guests
CREATE TABLE guests (
    GuestID INT AUTO_INCREMENT PRIMARY KEY,
    Nama_Tamu VARCHAR(150),
    Kontak VARCHAR(20)
);

-- 2. Entitas Rooms
CREATE TABLE rooms (
    RoomID VARCHAR(10) PRIMARY KEY,
    Tipe VARCHAR(50),
    Status ENUM('READY', 'OCCUPIED', 'DIRTY', 'CLEANING')
);

-- 3. Entitas Reservations
CREATE TABLE reservations (
    ResID VARCHAR(20) PRIMARY KEY,
    GuestID INT,
    RoomID VARCHAR(10),
    Tgl_Masuk DATE,
    Tgl_Keluar DATE,
    Harga DECIMAL(12,2),
    Status ENUM('RESERVED', 'CHECKED_IN', 'CHECKED_OUT'),
    FOREIGN KEY (GuestID) REFERENCES guests(GuestID),
    FOREIGN KEY (RoomID) REFERENCES rooms(RoomID)
);

-- 4. Entitas Services (F&B)
CREATE TABLE services (
    ServiceID INT AUTO_INCREMENT PRIMARY KEY,
    ResID VARCHAR(20),
    Nama_Layanan VARCHAR(255),
    Harga DECIMAL(12,2),
    Status ENUM('PENDING', 'SERVED'),
    FOREIGN KEY (ResID) REFERENCES reservations(ResID)
);

-- 5. Entitas Invoices
CREATE TABLE invoices (
    InvoiceID INT AUTO_INCREMENT PRIMARY KEY,
    ResID VARCHAR(20),
    Total DECIMAL(15,2),
    Status ENUM('UNPAID', 'PAID'),
    FOREIGN KEY (ResID) REFERENCES reservations(ResID)
);

-- Insert Data Dummy Kamar untuk Pengujian
INSERT INTO rooms (RoomID, Tipe, Status) VALUES 
('101', 'Standard', 'READY'),
('102', 'Standard', 'READY'),
('401', 'Deluxe', 'READY'),
('501', 'Suite', 'READY');