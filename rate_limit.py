from collections import OrderedDict, deque
from time import monotonic


class RateLimit:
    def __init__(self, per_user, total):
        self.per_user = per_user
        self.total = total
        self.recent_users = OrderedDict()
        self.recent_requests = deque()

    def allow(self, user_id):
        now = monotonic()
        while self.recent_requests and self.recent_requests[0] <= now - 60:
            self.recent_requests.popleft()
        while self.recent_users:
            oldest = next(iter(self.recent_users.values()))
            if oldest[-1] > now - 30:
                break
            self.recent_users.popitem(last=False)

        if len(self.recent_requests) >= self.total:
            return False
        requests = self.recent_users.get(user_id)
        if requests is not None:
            while requests and requests[0] <= now - 30:
                requests.popleft()
            if len(requests) >= self.per_user:
                return False
        else:
            requests = deque()
            self.recent_users[user_id] = requests

        requests.append(now)
        self.recent_users.move_to_end(user_id)
        self.recent_requests.append(now)
        return True
