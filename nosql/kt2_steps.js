// КТ 2, шаги 1-5. Запуск:
//   docker compose exec mongo mongosh --quiet shop /nosql/kt2_steps.js
const sec = (k) => print(`#@ ${k}`);
const show = (cur) => cur.forEach((d) => { delete d._id; print(EJSON.stringify(d)); });
const agg = (p) => db.events.aggregate(p).forEach((d) => print(EJSON.stringify(d)));
const stats = () => {
  const s = db.events.find({ user_id: "u001" }).explain("executionStats").executionStats;
  let st = s.executionStages;
  while (st.inputStage) st = st.inputStage;
  print(`stage=${st.stage} totalDocsExamined=${s.totalDocsExamined} nReturned=${s.nReturned}`);
};

db.events.drop();

sec("step1");
const e = (event_time, user_id, event_type, product_id, category, price) =>
  ({ event_time: `2026-02-02T${event_time}`, user_id, event_type, product_id, category, price });
const res = db.events.insertMany([
  e("10:00:01", "u001", "view", "p100", "electronics", 14990),
  e("10:00:07", "u002", "view", "p205", "books", 590),
  e("10:00:15", "u001", "cart", "p100", "electronics", 14990),
  e("10:01:02", "u003", "view", "p310", "clothes", 2490),
  e("10:01:40", "u001", "purchase", "p100", "electronics", 14990),
  e("10:02:11", "u002", "cart", "p205", "books", 590),
  e("10:02:55", "u004", "view", "p100", "electronics", 14990),
  e("10:03:20", "u002", "purchase", "p205", "books", 590),
]);
print(`acknowledged: ${res.acknowledged}, вставлено: ${Object.keys(res.insertedIds).length}`);
print(`countDocuments: ${db.events.countDocuments()}`);

sec("step2");
print("-- все покупки");
show(db.events.find({ event_type: "purchase" }));
print("-- путь u001 во времени");
show(db.events.find({ user_id: "u001" }).sort({ event_time: 1 }));
print("-- просмотры электроники");
show(db.events.find({ category: "electronics", event_type: "view" }).limit(5));

sec("step3");
print("-- а) события по типам");
agg([{ $group: { _id: "$event_type", cnt: { $sum: 1 } } }, { $sort: { cnt: -1, _id: 1 } }]);
print("-- б) выручка по категориям");
agg([
  { $match: { event_type: "purchase" } },
  { $group: { _id: "$category", revenue: { $sum: "$price" } } },
  { $sort: { revenue: -1 } },
]);

sec("step4");
db.events.insertOne({ ...e("10:05:00", "u005", "purchase", "p310", "clothes", 2490), promo: "SALE10" });
print("-- документы с полем promo");
show(db.events.find({ promo: { $exists: true } }));
print("-- группировка по promo");
agg([{ $group: { _id: "$promo", cnt: { $sum: 1 } } }, { $sort: { cnt: -1 } }]);

sec("step5");
print("-- до индекса");
stats();
print(`createIndex: ${db.events.createIndex({ user_id: 1 })}`);
print("-- после индекса");
stats();
