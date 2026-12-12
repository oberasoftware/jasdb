package com.oberasoftware.jasdb.acl;

import com.oberasoftware.jasdb.api.index.query.SearchLimit;
import com.oberasoftware.jasdb.api.security.AccessMode;
import com.oberasoftware.jasdb.engine.StorageService;
import org.springframework.aop.framework.Advised;

import java.util.List;

import static org.mockito.Mockito.verify;

public class EntitySearchAuthorizationTest extends AbstractAuthorizationTest {
    public EntitySearchAuthorizationTest() {
        super(AccessMode.NONE, AccessMode.READ);
    }

    @Override
    protected AuthorizationOperation getOperation() {
        return (service, user, password) -> {
            var context = createContext(user, password);
            var limit = new SearchLimit(5);
            service.search(context, null, limit, List.of());
            var target = (StorageService) ((Advised) service).getTargetSource().getTarget();
            verify(target).search(context, null, limit, List.of());
        };
    }
}
