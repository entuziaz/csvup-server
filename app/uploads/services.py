from operator import index
import pandas as pd
from sqlalchemy.orm import Session
from . import models
from datetime import datetime
from fastapi import status, HTTPException
import logging


logger = logging.getLogger(__name__)


def process_csv_upload(df_iter, file_name: str, db: Session):
    """
    Reads a CSV file in chunks and bulk inserts/updates records in the database.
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
       
        # checking for duplicates in BATCHES of 1000
        total_rows = 0
        batch_size = 1000
        successful_rows = 0
        duplicate_rows = 0
        errors = []
        days_map = {"Monday": 0, "Tuesday": 1, "Wednesday": 2, "Thursday": 3, 
                  "Friday": 4, "Saturday": 5, "Sunday": 6}
        
        for chunk in df_iter:
            total_rows += len(chunk)
            # preprocess chunk
            chunk["timestamp"] = pd.to_datetime(
                chunk["timestamp"], errors="coerce", format="%Y-%m-%d %H:%M:%S" 
            )
            chunk["transaction_day_of_week"] = chunk["transaction_day_of_week"].map(days_map)

            bool_cols = [
                "has_multiple_accounts", "is_weekend_transaction", "is_nighttime_transaction",
                "is_vpn_used", "is_proxy_used", "is_new_device", "is_new_location",
                "has_multiple_devices", "is_blacklisted_card", "is_blacklisted_device",
                "is_high_risk_country", "has_chargeback_history", "previous_fraudulent_activity",
                "account_fraud_reported", "is_high_risk_behavior"
            ]
            for col in bool_cols:
                if col in chunk:
                    chunk[col] = chunk[col].astype(bool)

            # Check for duplicates in the current chunk
            transaction_ids = chunk["transaction_id"].tolist()
            db_rows = db.query(models.Transaction.transaction_id)\
                        .filter(models.Transaction.transaction_id.in_(transaction_ids))\
                        .all()
            existing_ids = set(row[0] for row in db_rows)

            new_rows = chunk[~chunk["transaction_id"].isin(existing_ids)]
            duplicate_rows += len(chunk) - len(new_rows)

            # Convert DataFrame to list of dicts for bulk insert
            rows_list = new_rows.to_dict(orient="records")

            try:
                db.bulk_insert_mappings(models.Transaction, rows_list)
                successful_rows += len(rows_list)
            except Exception as e:
                # On failure, log but don’t crash whole process
                for row in rows_list:
                    try:
                        db.add(models.Transaction(**row))
                    except Exception as inner_e:
                        errors.append({"transaction_id": row.get("transaction_id"), "error": str(inner_e)})
            db.flush()

        # Update upload history record
        upload_record.rows_processed = successful_rows

        if successful_rows == 0:
            upload_record.status = "failed"
        elif errors:
            upload_record.status = "partial"
        else:
            upload_record.status = "success"

        upload_record.details = {
            "errors": errors[:10],  # Store first 10 errors
            "duplicates": duplicate_rows
        }

        db.commit()

        return {
            "status": upload_record.status,
            "filename": file_name,
            "total_rows": total_rows,
            "successful_rows": successful_rows,
            "failed_rows": len(errors),
            "duplicate_rows": duplicate_rows,
            "upload_id": upload_record.upload_id,           
        }

    except Exception as e:
        db.rollback()
        logger.error(f"---Error while parsing CSV: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="CSV processing failed."
        )

# Perf Updates:
# - batch duplicate checking (1k chunks and query all at once, faster)
# - batch db flush(nolonger commit after each row, keeps in temp memory and flushes every 1k
# - merge does new inserts & commits once at the end, faster