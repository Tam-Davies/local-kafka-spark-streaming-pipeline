
import streamlit as st
import uuid
from datetime import datetime, timezone

from producer.producer import publish_event, close_producer

st.set_page_config(
    page_title="Customer Registration",
    page_icon="👤",
    layout="centered"
)

st.title("Customer Registration")
st.caption("Submit customer details to the Kafka streaming pipeline.")

with st.form("customer_form"):
    full_name = st.text_input("Full Name")
    email = st.text_input("Email Address")
    phone = st.text_input("Phone Number")
    city = st.text_input("City")

    submitted = st.form_submit_button("Register Customer")

if submitted:
    if not all([full_name.strip(), email.strip(), phone.strip(), city.strip()]):
        st.error("Please complete all fields.")

    elif "@" not in email:
        st.error("Enter a valid email address.")

    else:
        customer_event = {
            "event_id": str(uuid.uuid4()),
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
            "event_type": "customer_registered",
            "source": "web_form",
            "customer": {
                "full_name": full_name.strip(),
                "email": email.strip(),
                "phone": phone.strip(),
                "city": city.strip()
            }
        }

        try:
            metadata = publish_event(customer_event)

            st.success("Customer event successfully published!")
            st.json(customer_event)

            st.caption(
                f"Kafka partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

        except Exception as error:
            st.error(f"Kafka publishing failed: {error}")
