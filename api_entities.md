API курьерской службы — описание сущностей



1\. Список полей, необходимых для витрины



| Поле в витрине | Источник | Описание |

|----------------|----------|----------|

| courier\_id | API `/couriers` → `\_id` | Идентификатор курьера |

| courier\_name | API `/couriers` → `name` | Имя курьера |

| settlement\_year | API `/deliveries` → `order\_ts` | Год заказа |

| settlement\_month | API `/deliveries` → `order\_ts` | Месяц заказа |

| orders\_count | агрегация по `order\_id` | Количество заказов за месяц |

| orders\_total\_sum | DDS → `fct\_product\_sales.total\_sum` | Сумма заказов |

| rate\_avg | API `/deliveries` → `rate` | Средний рейтинг курьера |

| order\_processing\_fee | расчётное | `orders\_total\_sum \* 0.25` |

| courier\_order\_sum | расчётное по рейтингу | % от `orders\_total\_sum`, но не менее минимума |

| courier\_tips\_sum | API `/deliveries` → `tip\_sum` | Чаевые (с вычетом 5% комиссии) |

| courier\_reward\_sum | расчётное | `courier\_order\_sum + courier\_tips\_sum \* 0.95` |



\---



2\. Таблицы в DDS, используемые для витрины



| Таблица | Уже существует? | Новая? | Назначение |

|---------|----------------|--------|------------|

| `dds.dm\_orders` | True | | Заказы (из MongoDB) |

| `dds.dm\_couriers` | False | True | Измерение «Курьеры» |

| `dds.fct\_deliveries` | False | True | Факты доставок (связь заказа и курьера) |

| `dds.fct\_product\_sales` | True | | Факты продаж (суммы заказов) |



\---



3\. Сущности и поля, загружаемые из API



3.1. Метод `/couriers`

Используется для получения списка курьеров.



| Поле в ответе API | Поле в STG | Поле в DDS |

|------------------|------------|------------|

| `\_id` | `courier\_id` | `courier\_id` |

| `name` | `courier\_name` | `courier\_name` |



3.2. Метод `/deliveries`

Используется для получения доставок.



| Поле в ответе API | Поле в STG | Поле в DDS |

|------------------|------------|------------|

| `order\_id` | `order\_id` | связь с `dm\_orders.order\_key` |

| `order\_ts` | `order\_ts` | не хранится в DDS, используется для фильтрации |

| `delivery\_id` | `delivery\_id` | не используется в витрине |

| `courier\_id` | `courier\_id` | связь с `dm\_couriers.courier\_id` |

| `address` | `address` | не используется в витрине |

| `delivery\_ts` | `delivery\_ts` | `fct\_deliveries.delivery\_ts` |

| `rate` | `rate` | `fct\_deliveries.rate` |

| `tip\_sum` | `tip\_sum` | `fct\_deliveries.tip\_sum` |



\---



4\. Структура STG-слоя (сырые данные)





'stg.couriers'

| Колонка | Тип | Описание |

|---------|-----|----------|

| `id` | SERIAL | суррогатный ключ |

| `courier\_id` | VARCHAR | ID курьера из API |

| `courier\_name` | VARCHAR | имя курьера |

| `load\_dttm` | TIMESTAMP | время загрузки |



'stg.deliveries'

| Колонка | Тип | Описание |

|---------|-----|----------|

| `id` | SERIAL | суррогатный ключ |

| `order\_id` | VARCHAR | ID заказа (связь с MongoDB) |

| `order\_ts` | TIMESTAMP | дата и время заказа |

| `delivery\_id` | VARCHAR | ID доставки |

| `courier\_id` | VARCHAR | ID курьера |

| `address` | TEXT | адрес доставки |

| `delivery\_ts` | TIMESTAMP | дата и время доставки |

| `rate` | INTEGER | оценка (1–5) |

| `tip\_sum` | NUMERIC | чаевые |

| `load\_dttm` | TIMESTAMP | время загрузки |



\---



5\. Структура DDS-слоя (детальные данные)



'dds.dm\_couriers'

| Колонка | Тип | Описание |

|---------|-----|----------|

| `id` | SERIAL | суррогатный ключ |

| `courier\_id` | VARCHAR | бизнес-идентификатор |

| `courier\_name` | VARCHAR | имя курьера |



'dds.fct\_deliveries'

| Колонка | Тип | Описание |

|---------|-----|----------|

| `id` | SERIAL | суррогатный ключ |

| `order\_id` | INTEGER | FK на `dm\_orders.id` |

| `courier\_id` | INTEGER | FK на `dm\_couriers.id` |

| `delivery\_ts` | TIMESTAMP | дата и время доставки |

| `rate` | INTEGER | оценка (1–5) |

| `tip\_sum` | NUMERIC | чаевые |





6\. Витрина `cdm.dm\_courier\_ledger`



| Колонка | Тип | Описание |

|---------|-----|----------|

| `id` | SERIAL | суррогатный ключ |

| `courier\_id` | VARCHAR | ID курьера |

| `courier\_name` | VARCHAR | имя курьера |

| `settlement\_year` | INTEGER | год отчёта |

| `settlement\_month` | INTEGER | месяц отчёта (1–12) |

| `orders\_count` | INTEGER | количество заказов |

| `orders\_total\_sum` | NUMERIC | общая сумма заказов |

| `rate\_avg` | NUMERIC(5,2) | средний рейтинг |

| `order\_processing\_fee` | NUMERIC | комиссия 25% |

| `courier\_order\_sum` | NUMERIC | выплата за заказы (по рейтингу) |

| `courier\_tips\_sum` | NUMERIC | чаевые (с вычетом 5%) |

| `courier\_reward\_sum` | NUMERIC | итоговая выплата |

