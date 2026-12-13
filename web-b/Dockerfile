FROM nginx:1.27-alpine

COPY web-b/nginx.conf /etc/nginx/conf.d/default.conf
COPY web-b/index.html /usr/share/nginx/html/index.html
COPY web-b/styles.css /usr/share/nginx/html/styles.css
COPY web-b/app.js /usr/share/nginx/html/app.js

EXPOSE 80
