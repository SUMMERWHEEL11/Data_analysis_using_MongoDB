// MongoDB.java
import com.mongodb.client.*;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import org.bson.Document;
import org.bson.conversions.Bson;
import java.io.BufferedReader;
import java.io.FileReader;
import java.util.*;

import static com.mongodb.client.model.Filters.elemMatch;
import static com.mongodb.client.model.Filters.eq;

public class MongoDB {

    // Use env var MONGO_URI (set in PowerShell before running)
    private static final String CONNECTION_STRING =
            System.getenv("MONGO_URI") != null ? System.getenv("MONGO_URI")
                    : "mongodb+srv://g24ai2035_db_user:<BzIX0RHZGQQT1bTB>@bhaskar.juelrra.mongodb.net/";

    // Use your data files in the project data/ folder (adjust if you renamed file)
    private static final String CUSTOMER_FILE = "C:\\Users\\Bhaskar Adhikary\\Desktop\\BIG DATA ASSIGNMENT 4 TO 8\\ASSIGNMENT 7\\data\\customer.tbl";
    private static final String ORDERS_FILE   = "C:\\Users\\Bhaskar Adhikary\\Desktop\\BIG DATA ASSIGNMENT 4 TO 8\\ASSIGNMENT 7\\data\\orders.tbl";

    public static final String DATABASE_NAME = "mydb";

    private MongoClient mongoClient;
    private MongoDatabase db;

    public static void main(String[] args) throws Exception {
        MongoDB app = new MongoDB();
        app.connect();

        // drop collections so repeated runs are clean
        app.getDb().getCollection("customer").drop();
        app.getDb().getCollection("orders").drop();
        app.getDb().getCollection("custorders").drop();

        app.load();
        app.loadNest();

        System.out.println("query1 (cust 1000): " + app.query1(1000));
        System.out.println("query2 (order 32): " + app.query2(32));
        System.out.println("query2Nest (order 32): " + app.query2Nest(32));
        System.out.println("query3 (orders count): " + app.query3());
        System.out.println("query3Nest (orders count nested): " + app.query3Nest());

        System.out.println("Top5 customers (query4):");
        try (MongoCursor<Document> it = app.query4()) {
            while (it != null && it.hasNext()) System.out.println(it.next().toJson());
        }

        System.out.println("Top5 customers nested (query4Nest):");
        try (MongoCursor<Document> it = app.query4Nest()) {
            while (it != null && it.hasNext()) System.out.println(it.next().toJson());
        }

        // close client when done
        app.close();
    }

    public MongoDatabase connect() {
        mongoClient = MongoClients.create(CONNECTION_STRING);
        db = mongoClient.getDatabase(DATABASE_NAME);
        System.out.println("Connected to DB: " + DATABASE_NAME);
        return db;
    }

    public MongoDatabase getDb() {
        return db;
    }

    public void close() {
        if (mongoClient != null) mongoClient.close();
    }

    private String[] parseLine(String line) {
        if (line.endsWith("|")) line = line.substring(0, line.length() - 1);
        return line.split("\\|", -1);
    }

    public void load() throws Exception {
        MongoCollection<Document> custCol = db.getCollection("customer");
        MongoCollection<Document> orderCol = db.getCollection("orders");

        List<Document> custBatch = new ArrayList<>();
        List<Document> orderBatch = new ArrayList<>();
        final int BATCH = 1000;

        // load customers
        try (BufferedReader br = new BufferedReader(new FileReader(CUSTOMER_FILE))) {
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;
                String[] f = parseLine(line);
                // expecting 8 fields: c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal, c_mktsegment, c_comment
                try {
                    Document d = new Document("c_custkey", Integer.parseInt(f[0]))
                            .append("c_name", f[1])
                            .append("c_address", f[2])
                            .append("c_nationkey", f.length > 3 && !f[3].isEmpty() ? Integer.parseInt(f[3]) : null)
                            .append("c_phone", f.length > 4 ? f[4] : "")
                            .append("c_acctbal", f.length > 5 && !f[5].isEmpty() ? Double.parseDouble(f[5]) : 0.0)
                            .append("c_mktsegment", f.length > 6 ? f[6] : "")
                            .append("c_comment", f.length > 7 ? f[7] : "");
                    custBatch.add(d);
                } catch (Exception e) {
                    System.out.println("Skipping customer line due to parse error: " + line);
                }
                if (custBatch.size() >= BATCH) {
                    custCol.insertMany(new ArrayList<>(custBatch));
                    custBatch.clear();
                }
            }
            if (!custBatch.isEmpty()) custCol.insertMany(custBatch);
        }

        // load orders
        try (BufferedReader br = new BufferedReader(new FileReader(ORDERS_FILE))) {
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;
                String[] f = parseLine(line);
                // expecting 9 fields: o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment
                try {
                    Document d = new Document("o_orderkey", Integer.parseInt(f[0]))
                            .append("o_custkey", Integer.parseInt(f[1]))
                            .append("o_orderstatus", f.length > 2 ? f[2] : "")
                            .append("o_totalprice", f.length > 3 && !f[3].isEmpty() ? Double.parseDouble(f[3]) : 0.0)
                            .append("o_orderdate", f.length > 4 ? f[4] : "")
                            .append("o_orderpriority", f.length > 5 ? f[5] : "")
                            .append("o_clerk", f.length > 6 ? f[6] : "")
                            .append("o_shippriority", f.length > 7 && !f[7].isEmpty() ? Integer.parseInt(f[7]) : 0)
                            .append("o_comment", f.length > 8 ? f[8] : "");
                    orderBatch.add(d);
                } catch (Exception e) {
                    System.out.println("Skipping order line due to parse error: " + line);
                }
                if (orderBatch.size() >= BATCH) {
                    orderCol.insertMany(new ArrayList<>(orderBatch));
                    orderBatch.clear();
                }
            }
            if (!orderBatch.isEmpty()) orderCol.insertMany(orderBatch);
        }

        System.out.println("Loaded customers and orders into collections 'customer' and 'orders'.");
    }

    // Create nested collection custorders: each document = customer fields + orders:[...]
    public void loadNest() {
        MongoCollection<Document> custCol = db.getCollection("customer");
        MongoCollection<Document> orderCol = db.getCollection("orders");
        MongoCollection<Document> nestCol = db.getCollection("custorders");

        Map<Integer, List<Document>> ordersByCust = new HashMap<>();
        try (MongoCursor<Document> cursor = orderCol.find().iterator()) {
            while (cursor.hasNext()) {
                Document o = cursor.next();
                Integer ck = o.getInteger("o_custkey");
                if (ck == null) continue;
                ordersByCust.computeIfAbsent(ck, k -> new ArrayList<>()).add(o);
            }
        }

        List<Document> toInsert = new ArrayList<>();
        try (MongoCursor<Document> c = custCol.find().iterator()) {
            while (c.hasNext()) {
                Document cust = c.next();
                Integer ckey = cust.getInteger("c_custkey");
                Document custCopy = new Document(cust);
                custCopy.append("orders", ordersByCust.getOrDefault(ckey, Collections.emptyList()));
                toInsert.add(custCopy);
                if (toInsert.size() >= 1000) {
                    nestCol.insertMany(new ArrayList<>(toInsert));
                    toInsert.clear();
                }
            }
            if (!toInsert.isEmpty()) nestCol.insertMany(toInsert);
        }

        System.out.println("Created 'custorders' with nested orders.");
    }

    // query1: return customer name by custkey
    public String query1(int custkey) {
        MongoCollection<Document> col = db.getCollection("customer");
        Document doc = col.find(eq("c_custkey", custkey)).projection(new Document("c_name", 1).append("_id", 0)).first();
        if (doc == null) return null;
        return doc.getString("c_name");
    }

    // query2: return order date by order id from orders collection
    public String query2(int orderId) {
        MongoCollection<Document> col = db.getCollection("orders");
        Document doc = col.find(eq("o_orderkey", orderId)).projection(new Document("o_orderdate", 1).append("_id", 0)).first();
        if (doc == null) return null;
        return doc.getString("o_orderdate");
    }

    // query2 on nested
    public String query2Nest(int orderId) {
        MongoCollection<Document> col = db.getCollection("custorders");
        Document doc = col.find(elemMatch("orders", eq("o_orderkey", orderId)))
                .projection(new Document("orders.$", 1).append("_id", 0))
                .first();
        if (doc == null) return null;
        List<Document> orders = (List<Document>) doc.get("orders");
        if (orders == null || orders.isEmpty()) return null;
        return orders.get(0).getString("o_orderdate");
    }

    // query3: count in orders collection
    public long query3() {
        MongoCollection<Document> col = db.getCollection("orders");
        return col.countDocuments();
    }

    // query3 nested: sum sizes of orders arrays
    public long query3Nest() {
        MongoCollection<Document> col = db.getCollection("custorders");
        List<Bson> pipeline = Arrays.asList(
                new Document("$project", new Document("ordersCount", new Document("$size",
                        new Document("$ifNull", Arrays.asList("$orders", Collections.emptyList()))))),
                new Document("$group", new Document("_id", null).append("totalOrders", new Document("$sum", "$ordersCount")))
        );
        AggregateIterable<Document> res = col.aggregate(pipeline);
        Document out = res.first();
        if (out == null) return 0;
        Number n = (Number) out.get("totalOrders");
        return n != null ? n.longValue() : 0L;
    }

    // query4: top 5 customers by total order amount using orders + lookup customer
    public MongoCursor<Document> query4() {
        MongoCollection<Document> orders = db.getCollection("orders");
        List<Bson> pipeline = Arrays.asList(
                new Document("$group", new Document("_id", "$o_custkey").append("totalAmt", new Document("$sum", "$o_totalprice"))),
                new Document("$lookup", new Document("from", "customer").append("localField", "_id").append("foreignField", "c_custkey").append("as", "cust")),
                new Document("$unwind", "$cust"),
                new Document("$project", new Document("custkey", "$_id").append("c_name", "$cust.c_name").append("totalAmt", "$totalAmt")),
                new Document("$sort", new Document("totalAmt", -1)),
                new Document("$limit", 5)
        );
        return orders.aggregate(pipeline).iterator();
    }

    // query4 nested: top 5 using custorders
    public MongoCursor<Document> query4Nest() {
        MongoCollection<Document> col = db.getCollection("custorders");
        List<Bson> pipeline = Arrays.asList(
                new Document("$project",
                        new Document("c_custkey", 1)
                                .append("c_name", 1)
                                .append("totalAmt",
                                        new Document("$sum",
                                                new Document("$map",
                                                        new Document("input", new Document("$ifNull", Arrays.asList("$orders", Collections.emptyList())))
                                                                .append("as", "o")
                                                                .append("in", "$$o.o_totalprice")
                                                )
                                        )
                                )
                ),
                new Document("$sort", new Document("totalAmt", -1)),
                new Document("$limit", 5)
        );
        return col.aggregate(pipeline).iterator();
    }
}
