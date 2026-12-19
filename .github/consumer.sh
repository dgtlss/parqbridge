#!/bin/bash
set -eu
# Use a disposable directory with a fresh Laravel application.
package="$(pwd)"
version="$1"
target="$2"
composer create-project laravel/laravel "$target" "^$version.0" --no-install --no-scripts -n
cd "$target"
cp .env.example .env
touch database/database.sqlite
composer config repositories.parqbridge "{\"type\":\"path\",\"url\":\"$package\",\"options\":{\"versions\":{\"dgtlss/parqbridge\":\"2.x-dev\"}}}"
composer require dgtlss/parqbridge:2.x-dev --no-update
composer update --no-dev -n --prefer-dist
php artisan key:generate
php artisan vendor:publish --tag=parqbridge-migrations
php artisan vendor:publish --tag=parqbridge-config
php artisan migrate --force
php artisan parqbridge:doctor
php artisan parqbridge:export users --columns=id,name
php artisan parqbridge:export users --queue=warehouse --incremental=id
php artisan queue:work database --queue=warehouse --stop-when-empty --tries=1
php artisan parqbridge:status | tee status.txt
grep '"status": "completed"' status.txt
php artisan config:cache
php artisan parqbridge:tables
php artisan config:clear
