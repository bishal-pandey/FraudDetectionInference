class MailTemplate():

    def suspicious(self, first_name, trans_id, amt, merchant, time):
        subject = "⚠️ Did you make this purchase?"
        message_body = f""" 
        Hi {first_name},

        We noticed an unusual transaction on your card :

        Transaction Details:
        - Transaction_id: {trans_id}
        - Amount: {amt}
        - Merchant: {merchant}
        - Time: {time}

        This doesn't match your usual spending pattern.

        Was this you?

        Questions? Call us: 1-800-FRAUD-HELP
        """
        return subject, message_body
    
    def high_confidence(self,first_name, trans_id, amt, merchant, time):
        subject =  '🚨 Your card has been blocked - Suspicious activity detected'
        message_body = f"""
        Hi {first_name},

        Fradulant Transaction detected.
        For your security, we've temporarily blocked your card .

        Blocked Transaction:
        - Transaction_id: {trans_id}
        - Amount: {amt}
        - Merchant: {merchant}
        - Time: {time}

        If this WAS you:
        [UNBLOCK & APPROVE] (requires verification)

        If this was NOT you:
        [CONFIRM FRAUD] - We'll handle it

        Your account is safe. No action needed if you confirm this is fraud.

        Need immediate help? Call 1-800-FRAUD-911
        """
        return subject, message_body 