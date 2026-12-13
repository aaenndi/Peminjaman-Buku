FROM nginx:1.27-alpine

COPY web-a/nginx.conf /etc/nginx/conf.d/default.conf
COPY web-a/index.html /usr/share/nginx/html/index.html
COPY web-a/styles.css /usr/share/nginx/html/styles.css
COPY web-a/app.js /usr/share/nginx/html/app.js

EXPOSE 80
