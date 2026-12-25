
import streamlit as st
import uuid
from datetime import datetime, timezone

from producer.producer import publish_event

st.set_page_config(
    page_title="Customer Registration",
    page_icon="👤",
    layout="centered"
)

# Initialize application state
if "registration_result" not in st.session_state:
    st.session_state.registration_result = None

if "form_version" not in st.session_state:
    st.session_state.form_version = 0


def register_customer():
    version = st.session_state.form_version

    full_name = st.session_state[f"name_{version}"].strip()
    email = st.session_state[f"email_{version}"].strip()
    phone = st.session_state[f"phone_{version}"].strip()
    city = st.session_state[f"city_{version}"].strip()

    if not all([full_name, email, phone, city]):
        st.session_state.registration_result = {
            "success": False,
            "message": "Please complete all fields."
        }
        return

    if "@" not in email:
        st.session_state.registration_result = {
            "success": False,
            "message": "Enter a valid email address."
        }
        return

    event = {
        "event_id": str(uuid.uuid4()),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "event_type": "customer_registered",
        "source": "web_form",
        "customer": {
            "full_name": full_name,
            "email": email,
            "phone": phone,
            "city": city
        }
    }

    try:
        metadata = publish_event(event)

        st.session_state.registration_result = {
            "success": True,
            "message": "Customer successfully registered!",
            "event": event,
            "partition": metadata.partition,
            "offset": metadata.offset
        }

        # Generate fresh widget keys to reset the form
        st.session_state.form_version += 1

    except Exception as error:
        st.session_state.registration_result = {
            "success": False,
            "message": f"Kafka publishing failed: {error}"
        }


st.title("Customer Registration")
st.caption("Submit customer details to the Kafka streaming pipeline.")

version = st.session_state.form_version

with st.form("customer_registration_form"):
    st.text_input("Full Name", key=f"name_{version}")
    st.text_input("Email Address", key=f"email_{version}")
    st.text_input("Phone Number", key=f"phone_{version}")
    st.text_input("City", key=f"city_{version}")

    st.form_submit_button(
        "Register Customer",
        on_click=register_customer
    )


# Display registration result
result = st.session_state.registration_result

if result:
    if result["success"]:
        st.success(result["message"])

        st.json(result["event"])

        st.caption(
            f"Kafka partition: {result['partition']} | "
            f"Offset: {result['offset']}"
        )

    else:
        st.error(result["message"])
