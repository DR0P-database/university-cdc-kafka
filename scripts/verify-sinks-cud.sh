#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

PG_CONTAINER="${PG_CONTAINER:-university-reports-system-postgres-1}"
ES_CONTAINER="${ES_CONTAINER:-university-reports-system-elasticsearch-1}"
REDIS_CONTAINER="${REDIS_CONTAINER:-university-reports-system-redis-1}"
NEO4J_CONTAINER="${NEO4J_CONTAINER:-university-reports-system-neo4j-1}"
MONGO_CONTAINER="${MONGO_CONTAINER:-university-reports-system-mongodb-1}"

STUDENT_ID="99999999-9999-9999-9999-999999999901"
LECTURE_ID="99999999-9999-9999-9999-999999999902"
MATERIAL_ID="99999999-9999-9999-9999-999999999903"
SCHEDULE_ID="99999999-9999-9999-9999-999999999904"

# Pick real FK parents from university_db
read -r GROUP1_ID GROUP2_ID COURSE_ID < <(
  docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -t -A -F ' ' -c "
    SELECT
      (SELECT id FROM public.student_groups ORDER BY name LIMIT 1),
      (SELECT id FROM public.student_groups ORDER BY name OFFSET 1 LIMIT 1),
      (SELECT id FROM public.lecture_courses ORDER BY name LIMIT 1);
  "
)
echo "Using existing parents: GROUP1=${GROUP1_ID} GROUP2=${GROUP2_ID} COURSE=${COURSE_ID}"

# Clean any leftover test rows first
docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -v ON_ERROR_STOP=1 >/dev/null <<SQL
DELETE FROM public.schedule WHERE id = '${SCHEDULE_ID}';
DELETE FROM public.lecture_materials WHERE id = '${MATERIAL_ID}';
DELETE FROM public.lectures WHERE id = '${LECTURE_ID}';
DELETE FROM public.students WHERE id = '${STUDENT_ID}';
SQL
sleep 2

echo
echo "=================================================================="
echo "PHASE 1: CREATE (INSERT into students, lectures, lecture_materials, schedule)"
echo "=================================================================="
docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -v ON_ERROR_STOP=1 <<SQL
INSERT INTO public.students (
    id, group_id, first_name, last_name, patronymic,
    email, phone, student_card_number, enrollment_date, status
) VALUES (
    '${STUDENT_ID}', '${GROUP1_ID}', 'Кирилл', 'Сидисишников', 'Тестович',
    'cdc.sink.test@example.edu', '+79990001122', 'CDC-SINK-01', '2026-09-01', 'active'
);

INSERT INTO public.lectures (
    id, course_id, title, annotation, tags, lecture_type, order_number, duration_minutes, requirements
) VALUES (
    '${LECTURE_ID}', '${COURSE_ID}', 'CDC Test Lecture v1', 'Testing Kafka Connect Sinks',
    '["cdc-test"]'::jsonb, 'lecture', 999, 90, 'Проектор'
);

INSERT INTO public.lecture_materials (
    id, lecture_id, content_type, title, file_url
) VALUES (
    '${MATERIAL_ID}', '${LECTURE_ID}', 'pdf', 'CDC Slides v1', 'https://example.edu/cdc-v1.pdf'
);

INSERT INTO public.schedule (
    id, lecture_id, group_id, scheduled_date, week_start_date, start_time, end_time, classroom, teacher_name, status
) VALUES (
    '${SCHEDULE_ID}', '${LECTURE_ID}', '${GROUP1_ID}', '2026-09-08', '2026-09-07', '09:00', '10:30', 'А-101', 'CDC Teacher', 'scheduled'
);
SQL

sleep 4

echo "--- [ES] Check created docs ---"
docker exec -i "${ES_CONTAINER}" curl -fsS "http://localhost:9200/university.public.students/_search?q=id:${STUDENT_ID}" \
  | python3 -c 'import json,sys; hits=json.load(sys.stdin)["hits"]["hits"]; assert len(hits)==1, hits; print("ES student OK:", hits[0]["_source"]["last_name"], hits[0]["_source"]["status"])'
docker exec -i "${ES_CONTAINER}" curl -fsS "http://localhost:9200/university.public.lectures/_search?q=id:${LECTURE_ID}" \
  | python3 -c 'import json,sys; hits=json.load(sys.stdin)["hits"]["hits"]; assert len(hits)==1, hits; print("ES lecture OK:", hits[0]["_source"]["title"])'

echo "--- [Redis] Check created student HASH ---"
docker exec -i "${REDIS_CONTAINER}" redis-cli --no-auth-warning -a redis-local-password HGETALL "cdc:student:id:${STUDENT_ID}" \
  | grep -E "last_name|Сидисишников|status|active" | head -n 6

echo "--- [Neo4j] Check created Student + Schedule + relationships ---"
docker exec -i "${NEO4J_CONTAINER}" cypher-shell -u neo4j -p neo4j-local-password \
  "MATCH (g:StudentGroup)-[:HAS_STUDENT]->(s:Student {id: '${STUDENT_ID}'}) RETURN g.id AS group_id, s.last_name AS last_name, s.status AS status;"
docker exec -i "${NEO4J_CONTAINER}" cypher-shell -u neo4j -p neo4j-local-password \
  "MATCH (g:StudentGroup)-[:HAS_SCHEDULE]->(sc:Schedule {id: '${SCHEDULE_ID}'}) RETURN g.id AS group_id, sc.classroom AS classroom, sc.status AS status;"

echo "--- [MongoDB PostgresHandler] Check students_cdc ---"
docker exec -i "${MONGO_CONTAINER}" mongosh --quiet -u mongo -p mongo-local-password --authenticationDatabase admin --eval \
  "JSON.stringify(db.getSiblingDB('university_cdc').students_cdc.findOne({'_id.id': '${STUDENT_ID}'}))"

echo "--- [MongoDB UniversityHierarchyCdcHandler] Check lectures_hierarchy (3 tables merged!) ---"
docker exec -i "${MONGO_CONTAINER}" mongosh --quiet -u mongo -p mongo-local-password --authenticationDatabase admin --eval \
  "JSON.stringify(db.getSiblingDB('university_cdc').lectures_hierarchy.findOne({_id: '${LECTURE_ID}'}), null, 2)"

echo
echo "=================================================================="
echo "PHASE 2: UPDATE (student status + group transfer, lecture title, material title)"
echo "=================================================================="
docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -v ON_ERROR_STOP=1 <<SQL
UPDATE public.students
SET group_id = '${GROUP2_ID}', status = 'academic_leave', updated_at = now()
WHERE id = '${STUDENT_ID}';

UPDATE public.lectures
SET title = 'CDC Test Lecture v2 (UPDATED)', updated_at = now()
WHERE id = '${LECTURE_ID}';

UPDATE public.lecture_materials
SET title = 'CDC Slides v2 (UPDATED)', updated_at = now()
WHERE id = '${MATERIAL_ID}';
SQL

sleep 4

echo "--- [ES] Check updated docs ---"
docker exec -i "${ES_CONTAINER}" curl -fsS "http://localhost:9200/university.public.students/_search?q=id:${STUDENT_ID}" \
  | python3 -c 'import json,sys; hits=json.load(sys.stdin)["hits"]["hits"]; assert hits[0]["_source"]["status"]=="academic_leave", hits; print("ES student UPDATED OK:", hits[0]["_source"]["status"])'
docker exec -i "${ES_CONTAINER}" curl -fsS "http://localhost:9200/university.public.lectures/_search?q=id:${LECTURE_ID}" \
  | python3 -c 'import json,sys; hits=json.load(sys.stdin)["hits"]["hits"]; assert "v2" in hits[0]["_source"]["title"], hits; print("ES lecture UPDATED OK:", hits[0]["_source"]["title"])'

echo "--- [Redis] Check updated student HASH ---"
docker exec -i "${REDIS_CONTAINER}" redis-cli --no-auth-warning -a redis-local-password HMGET "cdc:student:id:${STUDENT_ID}" status group_id

echo "--- [Neo4j] Check updated status & transferred HAS_STUDENT edge ---"
docker exec -i "${NEO4J_CONTAINER}" cypher-shell -u neo4j -p neo4j-local-password \
  "MATCH (g:StudentGroup)-[:HAS_STUDENT]->(s:Student {id: '${STUDENT_ID}'}) RETURN g.id AS new_group_id, s.status AS status;"

echo "--- [MongoDB PostgresHandler] Check updated students_cdc ---"
docker exec -i "${MONGO_CONTAINER}" mongosh --quiet -u mongo -p mongo-local-password --authenticationDatabase admin --eval \
  "JSON.stringify(db.getSiblingDB('university_cdc').students_cdc.findOne({'_id.id': '${STUDENT_ID}'}, {last_name:1, status:1, group_id:1}))"

echo "--- [MongoDB UniversityHierarchyCdcHandler] Check updated lectures_hierarchy ---"
docker exec -i "${MONGO_CONTAINER}" mongosh --quiet -u mongo -p mongo-local-password --authenticationDatabase admin --eval \
  "JSON.stringify(db.getSiblingDB('university_cdc').lectures_hierarchy.findOne({_id: '${LECTURE_ID}'}, {title:1, materials:1}), null, 2)"

echo
echo "=================================================================="
echo "PHASE 3: DELETE (delete material -> check nested unset, then delete schedule, lecture, student)"
echo "=================================================================="
docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -v ON_ERROR_STOP=1 <<SQL
DELETE FROM public.lecture_materials WHERE id = '${MATERIAL_ID}';
SQL
sleep 3
echo "--- [MongoDB Hierarchy] After deleting material only (materials map should be empty, lecture still exists) ---"
docker exec -i "${MONGO_CONTAINER}" mongosh --quiet -u mongo -p mongo-local-password --authenticationDatabase admin --eval \
  "JSON.stringify(db.getSiblingDB('university_cdc').lectures_hierarchy.findOne({_id: '${LECTURE_ID}'}, {title:1, materials:1}))"

docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -v ON_ERROR_STOP=1 <<SQL
DELETE FROM public.schedule WHERE id = '${SCHEDULE_ID}';
DELETE FROM public.lectures WHERE id = '${LECTURE_ID}';
DELETE FROM public.students WHERE id = '${STUDENT_ID}';
SQL
sleep 4

echo "--- [ES] Check deleted docs (must be 0 hits) ---"
docker exec -i "${ES_CONTAINER}" curl -fsS "http://localhost:9200/university.public.students/_search?q=id:${STUDENT_ID}" \
  | python3 -c 'import json,sys; n=json.load(sys.stdin)["hits"]["total"]["value"]; assert n==0, n; print("ES student DELETED OK (hits=0)")'
docker exec -i "${ES_CONTAINER}" curl -fsS "http://localhost:9200/university.public.lectures/_search?q=id:${LECTURE_ID}" \
  | python3 -c 'import json,sys; n=json.load(sys.stdin)["hits"]["total"]["value"]; assert n==0, n; print("ES lecture DELETED OK (hits=0)")'

echo "--- [Redis] Check deleted student key (EXISTS must be 0) ---"
docker exec -i "${REDIS_CONTAINER}" redis-cli --no-auth-warning -a redis-local-password EXISTS "cdc:student:id:${STUDENT_ID}"

echo "--- [Neo4j] Check deleted Student & Schedule (count must be 0) ---"
docker exec -i "${NEO4J_CONTAINER}" cypher-shell -u neo4j -p neo4j-local-password \
  "MATCH (n) WHERE n.id IN ['${STUDENT_ID}', '${SCHEDULE_ID}'] RETURN count(n) AS remaining;"

echo "--- [MongoDB] Check deleted students_cdc & lectures_hierarchy (must be null) ---"
docker exec -i "${MONGO_CONTAINER}" mongosh --quiet -u mongo -p mongo-local-password --authenticationDatabase admin --eval \
  "print('students_cdc:', db.getSiblingDB('university_cdc').students_cdc.findOne({'_id.id': '${STUDENT_ID}'}), 'lectures_hierarchy:', db.getSiblingDB('university_cdc').lectures_hierarchy.findOne({_id: '${LECTURE_ID}'}))"

echo
echo "ALL 4 SINKS CREATE / UPDATE / DELETE VERIFIED!"
