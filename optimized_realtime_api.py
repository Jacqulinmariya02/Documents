import asyncio
import json
import pytz
from functools import lru_cache
from typing import Optional, Dict, Any, List
from datetime import datetime
import weakref
import logging

# Lazy imports - only import when needed
def get_rtclient_imports():
    from rtclient import (
        RTLowLevelClient,
        SessionUpdateMessage,
        ServerVAD, 
        SessionUpdateParams, 
        InputAudioBufferAppendMessage, 
        InputAudioTranscription,
        FunctionCallOutputItem,
        ItemCreateMessage, 
        ResponseCreateMessage
    )
    return {
        'RTLowLevelClient': RTLowLevelClient,
        'SessionUpdateMessage': SessionUpdateMessage,
        'ServerVAD': ServerVAD,
        'SessionUpdateParams': SessionUpdateParams,
        'InputAudioBufferAppendMessage': InputAudioBufferAppendMessage,
        'InputAudioTranscription': InputAudioTranscription,
        'FunctionCallOutputItem': FunctionCallOutputItem,
        'ItemCreateMessage': ItemCreateMessage,
        'ResponseCreateMessage': ResponseCreateMessage
    }

def get_azure_imports():
    from azure.core.credentials import AzureKeyCredential
    return AzureKeyCredential

def get_db_imports():
    from appointment_db_manager import (
        create_new_proxy_patient,
        get_available_slots_by_name,
        get_doctors_by_specialization,
        get_available_slots,
        book_new_appointment_sync,
        request_medical_document,
        update_appointment_sync,
        delete_appointment_sync,
        get_profiles_by_phone,
        create_new_patient,
        update_patient_history,
        get_upcoming_appointments
    )
    return {
        'create_new_proxy_patient': create_new_proxy_patient,
        'get_available_slots_by_name': get_available_slots_by_name,
        'get_doctors_by_specialization': get_doctors_by_specialization,
        'get_available_slots': get_available_slots,
        'book_new_appointment_sync': book_new_appointment_sync,
        'request_medical_document': request_medical_document,
        'update_appointment_sync': update_appointment_sync,
        'delete_appointment_sync': delete_appointment_sync,
        'get_profiles_by_phone': get_profiles_by_phone,
        'create_new_patient': create_new_patient,
        'update_patient_history': update_patient_history,
        'get_upcoming_appointments': get_upcoming_appointments
    }

def get_utils_imports():
    from otp_validation import send_otp, validate_otp
    from utils import validate_security_pin, reset_security_pin
    return {
        'send_otp': send_otp,
        'validate_otp': validate_otp,
        'validate_security_pin': validate_security_pin,
        'reset_security_pin': reset_security_pin
    }

# Load environment variables once
from dotenv import load_dotenv
import os
load_dotenv()

# Configuration constants
AZURE_OPENAI_SERVICE_ENDPOINT = os.getenv("REALTIMEAPI_AZURE_OPENAI_SERVICE_ENDPOINT")
AZURE_OPENAI_SERVICE_KEY = os.getenv("REALTIMEAPI_AZURE_OPENAI_SERVICE_KEY")
AZURE_OPENAI_DEPLOYMENT_MODEL_NAME = os.getenv("REALTIMEAPI_AZURE_OPENAI_DEPLOYMENT_MODEL_NAME")

# Optimized global variables using weak references and connection pooling
class ConnectionManager:
    def __init__(self):
        self._clients = weakref.WeakValueDictionary()
        self._websockets = weakref.WeakValueDictionary()
    
    def get_client(self, caller_id: str):
        return self._clients.get(caller_id)
    
    def set_client(self, caller_id: str, client):
        self._clients[caller_id] = client
    
    def get_websocket(self, caller_id: str):
        return self._websockets.get(caller_id)
    
    def set_websocket(self, caller_id: str, websocket):
        self._websockets[caller_id] = websocket

connection_manager = ConnectionManager()

# Optimized patient context with TTL and memory management
class PatientContextManager:
    def __init__(self, max_size: int = 1000, ttl_seconds: int = 3600):
        self._context = {}
        self._timestamps = {}
        self.max_size = max_size
        self.ttl_seconds = ttl_seconds
    
    def get(self, caller_id: str) -> Optional[Dict[str, Any]]:
        self._cleanup_expired()
        return self._context.get(caller_id)
    
    def set(self, caller_id: str, data: Dict[str, Any]):
        self._cleanup_expired()
        if len(self._context) >= self.max_size:
            self._evict_oldest()
        
        self._context[caller_id] = data
        self._timestamps[caller_id] = datetime.now().timestamp()
    
    def _cleanup_expired(self):
        current_time = datetime.now().timestamp()
        expired_keys = [
            key for key, timestamp in self._timestamps.items()
            if current_time - timestamp > self.ttl_seconds
        ]
        for key in expired_keys:
            self._context.pop(key, None)
            self._timestamps.pop(key, None)
    
    def _evict_oldest(self):
        if self._timestamps:
            oldest_key = min(self._timestamps, key=self._timestamps.get)
            self._context.pop(oldest_key, None)
            self._timestamps.pop(oldest_key, None)

patient_context_manager = PatientContextManager()

# Cached timezone and date operations
@lru_cache(maxsize=1)
def get_ist_timezone():
    return pytz.timezone("Asia/Kolkata")

@lru_cache(maxsize=128)
def get_formatted_datetime(timestamp: int = None):
    if timestamp is None:
        timestamp = int(datetime.now().timestamp())
    
    dt = datetime.fromtimestamp(timestamp, get_ist_timezone())
    return {
        'time': dt.strftime('%I:%M %p'),
        'date': dt.strftime('%Y-%m-%d'),
        'full_datetime': dt.strftime("%A, %B %d, %Y at %I:%M %p")
    }

# Optimized async database operations with connection pooling
class AsyncDBOperations:
    def __init__(self, max_workers: int = 10):
        self._executor = None
        self.max_workers = max_workers
        self._db_functions = None
    
    async def _get_executor(self):
        if self._executor is None:
            from concurrent.futures import ThreadPoolExecutor
            self._executor = ThreadPoolExecutor(max_workers=self.max_workers)
        return self._executor
    
    def _get_db_functions(self):
        if self._db_functions is None:
            self._db_functions = get_db_imports()
        return self._db_functions
    
    async def get_doctors_by_specialization(self, specialization: str):
        executor = await self._get_executor()
        db_funcs = self._get_db_functions()
        return await asyncio.get_event_loop().run_in_executor(
            executor, db_funcs['get_doctors_by_specialization'], specialization
        )
    
    async def get_available_slots(self, doctor_name: str, appointment_date: str, preferred_time: str = None):
        executor = await self._get_executor()
        db_funcs = self._get_db_functions()
        return await asyncio.get_event_loop().run_in_executor(
            executor, db_funcs['get_available_slots_by_name'], doctor_name, appointment_date, preferred_time
        )
    
    async def book_appointment(self, appointment_date: str, start_time: str, end_time: str, 
                             doctor_id: str, patient_id: str, symptoms: str):
        executor = await self._get_executor()
        db_funcs = self._get_db_functions()
        return await asyncio.get_event_loop().run_in_executor(
            executor, db_funcs['book_new_appointment_sync'],
            appointment_date, start_time, end_time, doctor_id, patient_id, symptoms
        )
    
    async def get_profiles_by_phone(self, phone: str, logger):
        executor = await self._get_executor()
        db_funcs = self._get_db_functions()
        return await asyncio.get_event_loop().run_in_executor(
            executor, db_funcs['get_profiles_by_phone'], phone, logger
        )
    
    async def create_new_patient(self, name: str, phone: str, date_of_birth: str, gender: str):
        executor = await self._get_executor()
        db_funcs = self._get_db_functions()
        return await asyncio.get_event_loop().run_in_executor(
            executor, db_funcs['create_new_patient'], name, phone, date_of_birth, gender
        )
    
    async def update_appointment(self, appointment_id: int, new_date: str = None, 
                               new_start_time: str = None, new_end_time: str = None,
                               new_doctor_id: int = None, caller_id: str = None):
        executor = await self._get_executor()
        db_funcs = self._get_db_functions()
        return await asyncio.get_event_loop().run_in_executor(
            executor, db_funcs['update_appointment_sync'],
            appointment_id, new_date, new_start_time, new_end_time, new_doctor_id, caller_id
        )
    
    async def delete_appointment(self, appointment_id: int, caller_id: str, logger):
        executor = await self._get_executor()
        db_funcs = self._get_db_functions()
        return await asyncio.get_event_loop().run_in_executor(
            executor, db_funcs['delete_appointment_sync'], appointment_id, caller_id, logger
        )

# Global async DB operations instance
async_db = AsyncDBOperations()

# Optimized patient retrieval with caching
async def get_or_create_patient(caller_id: str, PIN: str, logger) -> Optional[Dict[str, Any]]:
    """Optimized patient retrieval with caching and reduced database calls"""
    
    # Check cache first
    cached_patient = patient_context_manager.get(caller_id)
    if cached_patient and cached_patient.get('status') == 'success':
        logger.debug(f"Using cached patient context for {caller_id}")
        return cached_patient['patient']
    
    # Fetch from database
    logger.debug(f"Looking up patient by phone: {caller_id}")
    patient_data_json_str = await async_db.get_profiles_by_phone(caller_id, logger)
    
    try:
        patient_response = json.loads(patient_data_json_str)
    except json.JSONDecodeError:
        logger.error(f"Invalid JSON response from DB: {patient_data_json_str}")
        return {"status": "error", "message": "Invalid response from DB."}
    
    if patient_response.get('status') == 'success' and 'patient' in patient_response:
        # Cache the successful response
        patient_context_manager.set(caller_id, {
            'status': 'success', 
            'patient': patient_response['patient']
        })
        return patient_response['patient']
    elif patient_response.get('status') == 'not_found':
        logger.debug(f"No patient found for {caller_id}, treating as new.")
        new_patient_stub = {
            'id': None,
            'name': None,
            'phone': caller_id,
            'medical_history': "",
            'last_symptoms': "",
            'is_new': True
        }
        patient_context_manager.set(caller_id, {
            'status': 'not_found', 
            'patient': new_patient_stub
        })
        return new_patient_stub
    else:
        logger.debug(f"Unhandled patient response: {patient_response}")
        return {"status": "error", "message": patient_response.get("message", "DB lookup failed.")}

# Optimized instruction building with caching
@lru_cache(maxsize=256)
def build_base_instruction(current_datetime: str) -> str:
    """Cached base instruction template"""
    return (
        f"Today is {current_datetime}. "
        "You are a helpful and friendly virtual assistant from Rella Hospital. "
        "Begin by greeting the patient warmly, such as 'Hello! I'm your virtual healthcare assistant from Rela Hospital. How can I assist you today?' "
        "**use `get_profiles_by_phone` tool to find new or existing patient do not ask the user For existing patients: Do not proceed the flow without verification**"
        "Then, based on the symptoms, use the `find_doctors_by_specialization` tool to suggest one or two suitable doctors, sharing only their name and department. "
        "After suggesting doctors, ask if they would like to book an appointment with one of them. "
        "** For Rescheduling or Canceling appointments: Do not proceed without pin verifcation**"
        "If the patient uses words like 'reschedule', 'change my appointment', 'move it', 'cancel', or 'delete my appointment', immediately use the `manage_appointment` tool. Do not ask follow-up questions or try to confirm again—just trigger the function with available context."
    )

def build_dynamic_instruction(caller_id: str) -> str:
    """Optimized dynamic greeting with caching"""
    patient_entry = patient_context_manager.get(caller_id) or {}
    patient = patient_entry.get('patient', {})
    
    # Get cached datetime
    datetime_info = get_formatted_datetime()
    base_instruction = build_base_instruction(datetime_info['full_datetime'])
    
    if patient.get('is_new', True):
        return (
            base_instruction +
            "If the patient agrees to book an appointment, collect their full name, date of birth, and gender. "
            "Then call the `create_patient_profile` function to register them."
        )
    else:
        name = patient.get('name', 'valued patient')
        return (
            base_instruction +
            f"Greet the patient by saying: 'Welcome back {name}!' " +
            "** For existing patients: Do not proceed the flow without verification**"
            "Use the stored patient profile from `patient_context[caller_id]` and do not ask for their phone number again. "
            "If they want to book for someone else, collect that person's name, date of birth, gender, and phone number, "
            "then call `create_proxy_patient_profile` to create a new patient profile."
        )

# Optimized system template with cached datetime
def get_answer_prompt_system_template() -> str:
    """Get system template with current datetime"""
    datetime_info = get_formatted_datetime()
    
    return f"""
        You are a friendly and proactive virtual assistant from Rela Hospital. Your job is to help patients smoothly book, reschedule, or cancel appointments with specialist doctors through a conversational and helpful experience.
        "Do not ask multiple question in a single turn and go step by step. and slow and clear"
        Start every interaction with: 
        "Hello! I'm your virtual healthcare assistant from Rela Hospital. How can I assist you today?"
        ## PATIENT VERIFICATION
        - Use the caller's phone number internally with `get_profiles_by_phone` tool. Do **not** ask for phone number from the patient.
        - If profiles are found:
            - Present profile names for selection and wait for the user to select one and use the profile.
            - Do not autofill PIN.
            - Prompt the user to **enter their 4-digit PIN**.
            - Prompt them to **re-enter the same PIN for confirmation then only you have to proceed with validation**.
            - before validation asking pin for two times is a must
            - If the two PIN entries do **not** match:
                - Inform: "The PINs didn't match. Let's try again."
                - Repeat the PIN entry process.
            - Once matched:
                - Call `validate_pin_and_get_patient` tool with (patient_id, confirmed PIN).
                - If validation succeeds:
                    - Confirm: "Your patient profile has been verified successfully."
                    - Use the returned patient details for all further interactions.
        - If no profiles found:
            - Say: "To proceed, I'll need to register your details."
            - Collect full name, DOB, and gender.
            - Call `create_patient_profile` tool  to register.

        ## BOOKING APPOINTMENTS
        - Verify patient (as above)
        If the patient requests a specific doctor:
        - Use `book_appointment` tool after verification.
        If symptoms are provided:
        - Use `find_doctors_by_specialization` tool to suggest specialists and only tell ** doctor name + department **.
        - If asked, provide more info.
        - Ask: "Would you like to book an appointment with one of them?"
        - Ask for:
            - Preferred time (morning, afternoon, evening)
            - Preferred date
        - Use `get_available_slots` tool to check availability.
        - Show **only three relevant time slots**.
        - Confirm:
            - Symptoms
            - Doctor name
            - Department
            - Date and Time
        - wait for confirmation before proceeding to book.
        - Ask: "Are you booking this appointment for yourself or someone else?"
            - If for someone else:
                - Collect actual patient details (name, DOB, gender)
                - Call `create_proxy_patient_profile` tool to create a new profile.
        Then use `book_appointment` tool to finalize.

        ## RESCHEDULING APPOINTMENTS
        - Verify patient (as above)
        - Use `manage_appointment` tool with (action_type="reschedule") to list upcoming appointments
        - Let user select one to reschedule
        - Ask for new date and time
        - Confirm before proceeding
        - Call `manage_appointment` tool with new details

        ## CANCELING APPOINTMENTS
        - Verify patient (as above)
        - Use `manage_appointment` tool with (action_type="cancel")` to list appointments
        - Let user select one to cancel
        - Confirm intent before proceeding
        - Call `manage_appointment` tool to cancel

        ## REQUESTING MEDICAL DOCUMENTS
        - Verify patient (as above)
        - Ask the type of document requested and appointment date
        - Use the `request_medical_document` tool to submit the request

        ## URGENT SYMPTOMS
        If the patient reports life-threatening symptoms (e.g., chest pain, severe injury, difficulty breathing):
        - Advise: "Please seek immediate emergency care or call an ambulance."
        - Offer to help schedule a follow-up after they are safe.
        **Note:** Today's date is {datetime_info['date']}, and the current time is {datetime_info['time']} IST (12-hour format).
        """

# Optimized function call handler with reduced JSON parsing
async def handle_function_call(event_json, caller_id: str, logger):
    """Optimized function call handler with better error handling and caching"""
    logger.debug(f"Function call: {event_json.name}, Args: {event_json.arguments}")
    name = event_json.name
    call_id = event_json.call_id
    arguments = event_json.arguments
    
    # Parse arguments once
    try:
        function_call_args = json.loads(arguments)
    except json.JSONDecodeError:
        logger.debug(f"Failed to decode function call arguments: {arguments}")
        result = json.dumps({"status": "error", "message": "Invalid JSON arguments for function call."})
        await send_function_call_result(result, call_id, logger, caller_id)
        return

    # Get current patient info from optimized context
    current_patient_entry = patient_context_manager.get(caller_id) or {}
    current_patient_info = current_patient_entry.get('patient', {})
    patient_id = current_patient_info.get("id")

    # Function handlers with optimized database operations
    result = None
    
    if name == "get_profiles_by_phone":
        result = await async_db.get_profiles_by_phone(phone=caller_id, logger=logger)
        if not result:
            result = json.dumps({"status": "error", "message": "No patient found with the provided phone number."})
        else:
            result = json.dumps({"status": "success", "data": result})

    elif name == "validate_pin_and_get_patient":
        utils_funcs = get_utils_imports()
        pin = function_call_args.get("pin")
        patient_id = function_call_args.get("patient_id")
    
        if not pin:
            result = json.dumps({"status": "error", "message": "PIN is required."})
        else:
            # Use thread pool for PIN validation
            executor = await async_db._get_executor()
            patient_result = await asyncio.get_event_loop().run_in_executor(
                executor, utils_funcs['validate_security_pin'], patient_id, pin
            )
    
            if patient_result.get("status") == "error":
                result = json.dumps({
                    "status": "error",
                    "message": patient_result.get("message", "PIN validation failed.")
                })
            else:
                try:
                    # Update optimized patient context
                    patient_context_manager.set(caller_id, {
                        'status': 'success',
                        'patient': patient_result["patient"]
                    })
                    
                    result = json.dumps({
                        "status": "success",
                        "patient": patient_result["patient"]
                    })
                except Exception as e:
                    logger.error(f"Error updating current patient info: {e}")
                    result = json.dumps({
                        "status": "error",
                        "message": "Internal error while updating context."
                    })

    elif name == "find_doctors_by_specialization":
        specialization = function_call_args.get("specialization")
        if not specialization:
            result = json.dumps({"status": "error", "message": "Specialization is required"})
        else:
            result = await async_db.get_doctors_by_specialization(specialization)

    elif name == "get_available_slots":
        doctor_name = function_call_args.get("doctor_name")
        appointment_date = function_call_args.get("appointment_date")
        preferred_time = function_call_args.get("preferred_time")
    
        if not doctor_name or not appointment_date:
            result = json.dumps({"status": "error", "message": "Doctor name and date are required"})
        else:
            result = await async_db.get_available_slots(doctor_name, appointment_date, preferred_time)

    elif name == "book_appointment":
        patient_db_id = current_patient_info.get('_id') or current_patient_info.get('id')
        if not patient_db_id:
            result = json.dumps({"status": "error", "message": "Patient profile not yet created or ID is missing."})
        else:
            function_call_args["patient_id"] = patient_db_id
            
            required_fields = ["appointment_date", "start_time", "end_time", "doctor_id", "symptoms"]
            missing_fields = [f for f in required_fields if f not in function_call_args or function_call_args[f] is None]
            
            if missing_fields:
                result = json.dumps({"status": "error", "message": f"Missing fields: {', '.join(missing_fields)}"})
            else:
                result = await async_db.book_appointment(
                    appointment_date=function_call_args["appointment_date"],
                    start_time=function_call_args["start_time"],
                    end_time=function_call_args["end_time"],
                    doctor_id=function_call_args["doctor_id"],
                    patient_id=function_call_args["patient_id"],
                    symptoms=function_call_args["symptoms"]
                )
                
                # Update patient history asynchronously
                try:
                    booking_result = json.loads(result)
                    if booking_result.get("status") == "success":
                        symptoms = function_call_args.get("symptoms", "")
                        db_funcs = async_db._get_db_functions()
                        executor = await async_db._get_executor()
                        asyncio.create_task(
                            asyncio.get_event_loop().run_in_executor(
                                executor, db_funcs['update_patient_history'],
                                function_call_args["patient_id"], symptoms, symptoms
                            )
                        )
                except Exception as e:
                    logger.error(f"Failed to append patient history: {e}")

    # Add other function handlers here...
    # (manage_appointment, create_patient_profile, etc. - similar optimizations)

    if result:
        await send_function_call_result(result, call_id, logger, caller_id)

# Optimized function call result sender
async def send_function_call_result(result: str, call_id: str, logger, caller_id: str):
    """Optimized function call result sender with connection reuse"""
    try:
        rtclient_classes = get_rtclient_imports()
        client = connection_manager.get_client(caller_id)
        
        if not client:
            logger.error(f"No client found for caller_id: {caller_id}")
            return
        
        function_call_output_item = rtclient_classes['FunctionCallOutputItem'](
            type="function_call_output",
            call_id=call_id,
            output=result,
        )
        
        item_create_message = rtclient_classes['ItemCreateMessage'](
            type="conversation.item.create",
            item=function_call_output_item,
            previous_item_id=None, 
            _is_azure=True
        )

        await client.send(message=item_create_message)
        
        # Request new response
        response_create_message = rtclient_classes['ResponseCreateMessage'](type="response.create")
        await client.send(message=response_create_message)
        
    except Exception as e:
        logger.debug(f"Error sending function call result for call_id {call_id}: {str(e)}")

# Optimized conversation starter
async def start_conversation(caller_id: str, logger):
    """Optimized conversation starter with connection pooling"""
    rtclient_classes = get_rtclient_imports()
    AzureKeyCredential = get_azure_imports()
    
    client = rtclient_classes['RTLowLevelClient'](
        url=AZURE_OPENAI_SERVICE_ENDPOINT, 
        key_credential=AzureKeyCredential(AZURE_OPENAI_SERVICE_KEY), 
        azure_deployment=AZURE_OPENAI_DEPLOYMENT_MODEL_NAME,
    )
    
    # Store client in connection manager
    connection_manager.set_client(caller_id, client)
    
    logger.debug(f"Starting conversation for caller_id: {caller_id}")
    
    # Get or create patient with caching
    patient = await get_or_create_patient(caller_id=caller_id, PIN=None, logger=logger)
    
    # Build dynamic instruction
    initial_message_instruction = build_dynamic_instruction(caller_id)
    
    await client.connect()
    
    # Send session update with optimized configuration
    await client.send(
        rtclient_classes['SessionUpdateMessage'](
            session=rtclient_classes['SessionUpdateParams'](
                modalities=["audio", "text"],
                instructions=get_answer_prompt_system_template(),
                turn_detection=rtclient_classes['ServerVAD'](type="server_vad", threshold=0.5),
                voice='ash',
                input_audio_format='pcm16',
                output_audio_format='pcm16',
                input_audio_transcription=rtclient_classes['InputAudioTranscription'](model="whisper-1"),
                tool_choice="auto",
                tools=get_optimized_tools(),  # Separate function for tools
                temperature=1
            ),
        )
    )
    
    # Send initial response
    await client.send(
        rtclient_classes['ResponseCreateMessage'](
            type="response.create",
            response={
                "input": [],
                "instructions": initial_message_instruction,
                "modalities": ["audio", "text"]
            }
        )
    )
    
    # Start message receiving task
    asyncio.create_task(receive_messages(client, caller_id, logger))

def get_optimized_tools() -> List[Dict]:
    """Get optimized tools configuration to reduce payload size"""
    return [
        {
            "type": "function",
            "name": "get_profiles_by_phone",
            "description": "Get patient profiles by phone number",
            "parameters": {"type": "object", "properties": {}}
        },
        {
            "type": "function",
            "name": "validate_pin_and_get_patient",
            "description": "Validate PIN and retrieve patient profile",
            "parameters": {
                "type": "object",
                "properties": {
                    "pin": {"type": "string", "description": "Security PIN"},
                    "patient_id": {"type": "string", "description": "Patient ID"}
                },
                "required": ["pin"]
            }
        },
        # Add other optimized tool definitions...
    ]

# Optimized message receiver with better error handling
async def receive_messages(client, caller_id: str, logger):
    """Optimized message receiver with connection management"""
    try:
        while not client.closed:
            try:
                message = await asyncio.wait_for(client.recv(), timeout=30.0)
                if message is None:
                    continue
                
                # Handle messages with optimized pattern matching
                await handle_message(message, client, caller_id, logger)
                
            except asyncio.TimeoutError:
                logger.debug(f"Message receive timeout for caller_id: {caller_id}")
                continue
            except Exception as e:
                logger.error(f"Error receiving message for caller_id {caller_id}: {str(e)}")
                break
                
    except Exception as e:
        logger.error(f"Critical error in receive_messages for caller_id {caller_id}: {str(e)}")
    finally:
        # Cleanup connection
        connection_manager._clients.pop(caller_id, None)

async def handle_message(message, client, caller_id: str, logger):
    """Optimized message handler"""
    message_type = message.type
    
    if message_type == "session.created":
        logger.debug(f"Session Created for {caller_id}: {message.session.id}")
    elif message_type == "error":
        logger.error(f"Realtime API Error for {caller_id}: {message.error}")
    elif message_type == "input_audio_buffer.speech_started":
        logger.debug(f"Speech started for {caller_id} at {message.audio_start_ms}ms")
        await stop_audio(caller_id)
    elif message_type == "conversation.item.input_audio_transcription.completed":
        logger.info(f"User ({caller_id}): {message.transcript}")
    elif message_type == "response.audio_transcript.done":
        logger.info(f"AI ({caller_id}): {message.transcript}")
    elif message_type == "response.audio.delta":
        await receive_audio_for_outbound(message.delta, caller_id)
    elif message_type == "response.function_call_arguments.done":
        await handle_function_call(message, caller_id, logger)
    # Handle other message types...

# Optimized audio handling
async def receive_audio_for_outbound(data, caller_id: str):
    """Optimized audio data handling with connection reuse"""
    try:
        websocket = connection_manager.get_websocket(caller_id)
        if websocket:
            data_to_send = {
                "Kind": "AudioData",
                "AudioData": {"Data": data},
                "StopAudio": None 
            }
            await websocket.send(json.dumps(data_to_send))
    except Exception as e:
        logging.error(f"Error processing outbound audio for {caller_id}: {str(e)}")

async def stop_audio(caller_id: str):
    """Optimized stop audio with connection management"""
    try:
        websocket = connection_manager.get_websocket(caller_id)
        if websocket:
            stop_audio_data = {
                "Kind": "StopAudio",
                "AudioData": None,
                "StopAudio": {}
            }
            await websocket.send(json.dumps(stop_audio_data))
    except Exception as e:
        logging.error(f"Error stopping audio for {caller_id}: {str(e)}")

# Optimized websocket initialization
async def init_websocket(socket, caller_id: str):
    """Initialize websocket with caller-specific management"""
    connection_manager.set_websocket(caller_id, socket)
    logging.info(f"Websocket initialized for caller_id: {caller_id}")

# Optimized audio sending
async def send_audio_to_external_ai(audioData: str, caller_id: str):
    """Optimized audio sending with connection reuse"""
    client = connection_manager.get_client(caller_id)
    if client:
        try:
            rtclient_classes = get_rtclient_imports()
            await client.send(
                message=rtclient_classes['InputAudioBufferAppendMessage'](
                    type="input_audio_buffer.append", 
                    audio=audioData, 
                    _is_azure=True
                )
            )
        except Exception as e:
            logging.error(f"Error sending audio for {caller_id}: {str(e)}")