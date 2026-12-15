package com.cdclab.traffic;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.UUID;

/** One connection per lane. Each related pair is atomic at the source. */
final class RetailWriter {
  private final PreparedStatement catalog;
  private final PreparedStatement purchase;
  private final PreparedStatement price;
  private final Connection connection;

  RetailWriter(Connection connection) throws SQLException {
    this.connection = connection;
    connection.setAutoCommit(false);
    catalog =
        connection.prepareStatement(
            "UPDATE products SET stock_qty=stock_qty+1, updated_at=now() WHERE product_id=?");
    purchase =
        connection.prepareStatement(
            """
            WITH placed AS (
              INSERT INTO orders(order_id,customer_ref,status,total_cents)
              SELECT ?, 'synthetic-shopper', 'CONFIRMED', price_cents FROM products WHERE product_id=?
              RETURNING order_id,total_cents)
            INSERT INTO order_items(order_item_id,order_id,product_id,quantity,unit_price_cents)
            SELECT ?,order_id,?,1,total_cents FROM placed
            """);
    price =
        connection.prepareStatement(
            """
            WITH marked AS (
              UPDATE products SET price_cents=price_cents-1,updated_at=now() WHERE product_id=?
              RETURNING product_id,price_cents)
            INSERT INTO price_changes(price_change_id,product_id,old_price_cents,new_price_cents,reason,changed_by)
            SELECT ?,product_id,price_cents+1,price_cents,'promotion','synthetic-worker' FROM marked
            """);
  }

  void launch(RetailWorkloadModel model, int first, int count) throws SQLException {
    try (PreparedStatement insert =
        connection.prepareStatement(
            """
            INSERT INTO products(product_id,sku,name,price_cents,stock_qty)
            VALUES (?,?,'Synthetic retail product',10000,100)
            """)) {
      for (int i = first; i < first + count; i++) {
        insert.setObject(1, model.product(i));
        insert.setString(2, model.sku(i));
        insert.addBatch();
      }
      insert.executeBatch();
      connection.commit();
    }
  }

  void catalog(UUID product) throws SQLException {
    catalog.setObject(1, product);
    catalog.addBatch();
  }

  void order(UUID product, UUID id, UUID item) throws SQLException {
    purchase.setObject(1, id);
    purchase.setObject(2, product);
    purchase.setObject(3, item);
    purchase.setObject(4, product);
    purchase.addBatch();
  }

  void markdown(UUID product, UUID id) throws SQLException {
    price.setObject(1, product);
    price.setObject(2, id);
    price.addBatch();
  }

  void flush() throws SQLException {
    execute(catalog);
    execute(price);
    execute(purchase);
    connection.commit();
  }

  private static void execute(PreparedStatement statement) throws SQLException {
    for (int rows : statement.executeBatch()) {
      if (rows != 1) {
        throw new SQLException("Unexpected number of changed retail rows");
      }
    }
  }
}
