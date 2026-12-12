FROM node:20-bookworm-slim
WORKDIR /app
COPY package*.json ./
ENV NODE_ENV=production
RUN npm install --omit=dev
COPY . .
CMD ["npm","start"]
