from operator import index
import pandas as pd
from sqlalchemy.orm import Session
from . import models
from datetime import datetime
from fastapi import status, HTTPException
import logging


logger = logging.getLogger(__name__)


def process_csv_upload(df: pd.DataFrame, file_name: str, db: Session):
    """
    Reads a CSV file and bulk inserts/updates records in the database.
    Returns summary info for response.
    """   

    try:
        upload_record = models.UploadHistory(
            filename=file_name,
            uploaded_at=datetime.utcnow(),
            rows_processed=0,
            status="processing",
        )
        db.add(upload_record)
        db.flush()  
       
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", format="%Y-%m-%d %H:%M:%S")
        days_map = {"Monday": 0, "Tuesday": 1, "Wednesday": 2, "Thursday": 3, 
                  "Friday": 4, "Saturday": 5, "Sunday": 6}
        df["transaction_day_of_week"] = df["transaction_day_of_week"].map(days_map)

        # checking for duplicates in BATCHES of 1000
        existing_txn_id = set()
        transaction_ids = df["transaction_id"].tolist()

        batch_size = 1000
        for start in range(0, len(transaction_ids), batch_size):
            end = start + batch_size
            batch_ids = transaction_ids[start:end]

            # query db for any IDs that already exist in this batch
            db_rows = db.query(models.Transaction.transaction_id)\
                        .filter(models.Transaction.transaction_id.in_(batch_ids))\
                        .all()

            batch_existing = [row[0] for row in db_rows]

            # Add them into the set of already existing IDs
            for txn_id in batch_existing:
                existing_txn_id.add(txn_id)

                
        new_rows = df[~df["transaction_id"].isin(existing_txn_id)]
        successful_rows = 0
        # failed_rows = 0
        duplicate_rows = len(df) - len(new_rows)
        transactions = []
        errors = []

        # for row in new_rows.itertuples(index=True, name="Row"):
        for idx, row in enumerate(new_rows.itertuples(index=True, name="Row"), start=1):
            try:
                txn=models.Transaction(
                    transaction_id=row.transaction_id,
                    timestamp=row.timestamp.to_pydatetime() if not pd.isnull(row.timestamp) else None,
                    user_id=row.user_id,
                    account_age_days=row.account_age_days,
                    customer_tier=row.customer_tier,
                    kyc_level=row.kyc_level,
                    has_multiple_accounts=bool(row.has_multiple_accounts),
                    linked_card_count=row.linked_card_count,
                    transaction_amount=row.transaction_amount,
                    transaction_currency=row.transaction_currency,
                    transaction_type=row.transaction_type,
                    merchant_category=row.merchant_category,
                    merchant_id=row.merchant_id,
                    merchant_risk_score=row.merchant_risk_score,
                    transaction_hour=row.transaction_hour,
                    transaction_day_of_week=row.transaction_day_of_week,
                    is_weekend_transaction=bool(row.is_weekend_transaction),
                    is_nighttime_transaction=bool(row.is_nighttime_transaction),
                    device_id=row.device_id,
                    device_os=row.device_os,
                    device_type=row.device_type,
                    is_vpn_used=bool(row.is_vpn_used),
                    is_proxy_used=bool(row.is_proxy_used),
                    ip_address=row.ip_address,
                    ip_risk_score=row.ip_risk_score,
                    location_country=row.location_country,
                    location_city=row.location_city,
                    is_new_device=bool(row.is_new_device),
                    is_new_location=bool(row.is_new_location),
                    num_failed_attempts_24h=row.num_failed_attempts_24h,
                    prev_avg_txn_amount=row.prev_avg_txn_amount,
                    txn_amount_deviation=row.txn_amount_deviation,
                    daily_avg_spend=row.daily_avg_spend,
                    total_spend_last_7d=row.total_spend_last_7d,
                    transaction_recency=row.transaction_recency,
                    txn_velocity_1h=row.txn_velocity_1h,
                    txn_velocity_24h=row.txn_velocity_24h,
                    transaction_success_rate_24h=row.transaction_success_rate_24h,
                    has_multiple_devices=bool(row.has_multiple_devices),
                    is_blacklisted_card=bool(row.is_blacklisted_card),
                    is_blacklisted_device=bool(row.is_blacklisted_device),
                    is_high_risk_country=bool(row.is_high_risk_country),
                    distance_from_last_transaction=row.distance_from_last_transaction,
                    has_chargeback_history=bool(row.has_chargeback_history),
                    previous_fraudulent_activity=bool(row.previous_fraudulent_activity),
                    account_fraud_reported=bool(row.account_fraud_reported),
                    is_high_risk_behavior=bool(row.is_high_risk_behavior),
                    label=row.label
                )
                
                db.merge(txn)  # merge to handle duplicates by updating existing records
                successful_rows += 1

                # flush every 1000 rows
                if idx % batch_size == 0:
                    db.flush()
            
            except Exception as e:
                # failed_rows += 1
                errors.append({
                    "row": index + 1,  # 1-based index for readability
                    "error": str(e),
                    "transaction_id": getattr(row, 'transaction_id', 'unknown')
                })
                logger.error(f"Error processing row {index + 1}: {e}")

        # BATCH insert in 1000 txn chunks
        # if transactions:
        #     batch_size = 1000
        #     for i in range(0, len(transactions), batch_size):
        #         batch = transactions[i:i + batch_size]
        #         try:
        #             db.bulk_save_objects(batch)
        #             db.flush()  # Flush after each batch-catch DB errors early & manage memory
        #         except Exception as batch_error:
        #             logger.error(f"Error inserting batch {i//batch_size + 1}: {batch_error}")
        #             for j, transaction in enumerate(batch):
        #                 errors.append({
        #                     "row": "batch_error",
        #                     "error": str(batch_error),
        #                     "transaction_id": transaction.transaction_id
        #                 })
        #             successful_rows -= len(batch)  # Adjust successful count

        # Update upload history record
        upload_record.rows_processed = successful_rows
        upload_record.status = "success" if not errors else "partial"
        upload_record.details = {
            "errors": errors[:10], # Store first 10 errors
            "duplicates": duplicate_rows 
        }  
        
        db.commit()

        return {
            "filename": file_name,
            "total_rows": len(df),
            "successful_rows": successful_rows,
            "failed_rows": len(errors),
            "duplicate_rows": duplicate_rows,
            "upload_id": upload_record.upload_id
        }

    except Exception as e:
        db.rollback()
        logger.error(f"---Error while parsing CSV: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="CSV processing failed."
        )
