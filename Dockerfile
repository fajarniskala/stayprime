# UPGRADE JUGA KE NODE VERSI 20
FROM node:20-alpine
WORKDIR /app
COPY package*.json ./
RUN npm install
COPY . .
EXPOSE 3000
# BERUBAH: Menjalankan mode Live Reload (Nodemon)
CMD ["npm", "run", "dev"]