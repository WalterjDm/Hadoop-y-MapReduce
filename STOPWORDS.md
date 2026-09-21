# Stopwords

Archivo: src/main/resources/stopwords.txt

Idioma: inglés.
Codificación: UTF-8.
Formato: una entrada por línea.

Fuente: Snowball, "An English stop word list".
https://snowballstem.org/algorithms/english/stop.txt

Adaptaciones:
- Se eliminaron los comentarios y las líneas vacías.
- Se excluyeron no, nor y not para conservar las negaciones.

El procesador expandirá las contracciones antes de eliminar stopwords.
Las entradas contraídas de la fuente se conservan, aunque algunas dejarán
de aparecer como tokens después de esa expansión.

El job recibirá una ruta externa para este archivo. Hadoop lo distribuirá
mediante su caché y cada mapper lo cargará una sola vez en un Set<String>.

## Revisión inicial del dataset

Se inspeccionaron los primeros 10 000 registros:
- 2 330 estaban etiquetados como english.
- Todos pertenecían a The Witcher 3: Wild Hunt.

Se observaron URLs, etiquetas de formato de Steam, contracciones
y saltos de línea internos.

Estos elementos se tratarán mediante reglas de limpieza.
No se añadieron stopwords a partir de esta muestra.

La muestra permite identificar casos de formato, pero no es
representativa del vocabulario de todos los juegos del dataset.

Se conservarán valoraciones, negaciones, términos del dominio
y nombres propios. No se eliminarán palabras únicamente por
ser frecuentes.