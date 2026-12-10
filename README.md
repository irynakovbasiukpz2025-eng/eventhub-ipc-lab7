# EventHub — ЛР №7 (Варіант 1)

Локальна багатопроцесна служба подій та підписок (Publish/Subscribe) для Linux (C++17, POSIX API).

## Збирання та запуск (Linux / Ubuntu)
make
mkdir -p run
./server --port 50707 --dir run
./client --port 50707 --id A
./client --port 50707 --id B
./client --port 50707 --id C

## Команда (ПЗ-27)
- Ковбасюк І.В. — сервер (server.cpp), інтеграція
- Катинська Л. — клієнт (client.cpp)
- Лукащик Д. — допоміжний процес Archive та протокол (archive.cpp, proto.hpp)
- Черкасов Я. — навантажувальний тест T7 та скрипти тестування
