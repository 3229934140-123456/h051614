import logging

from mailserver import config
from mailserver.models import RecipientType
from mailserver.utils import (
    get_domain_from_address,
    get_local_part,
    is_local_domain,
    is_local_user,
)

logger = logging.getLogger("mailserver.router")


class AddressRouter:
    def route(self, recipient: str) -> RecipientType:
        domain = get_domain_from_address(recipient)
        if not domain:
            local = get_local_part(recipient)
            if is_local_user(local):
                return RecipientType.LOCAL
            logger.info("No domain, unknown local user: %s", recipient)
            return RecipientType.REMOTE

        if is_local_domain(domain):
            local = get_local_part(recipient)
            if is_local_user(local):
                return RecipientType.LOCAL
            logger.info("Local domain but unknown user: %s", recipient)
            return RecipientType.LOCAL

        return RecipientType.REMOTE

    def is_relay_allowed(self, sender: str, recipient: str) -> bool:
        domain = get_domain_from_address(recipient)
        if is_local_domain(domain):
            return True

        sender_domain = get_domain_from_address(sender)
        if is_local_domain(sender_domain):
            return True

        logger.warning(
            "Relay denied: sender=%s recipient=%s (neither local)", sender, recipient
        )
        return False

    def get_local_user(self, recipient: str) -> str:
        return get_local_part(recipient)

    def get_mx_hosts(self, domain: str) -> list[str]:
        try:
            import dns.resolver
            answers = dns.resolver.resolve(domain, "MX")
            hosts = sorted(answers, key=lambda r: r.preference)
            return [str(r.exchange).rstrip(".") for r in hosts]
        except Exception:
            logger.info("No MX for %s, falling back to A record", domain)
            return [domain]
