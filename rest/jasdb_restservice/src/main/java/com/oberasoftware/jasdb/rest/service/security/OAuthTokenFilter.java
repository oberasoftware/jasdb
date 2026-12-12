package com.oberasoftware.jasdb.rest.service.security;

import com.oberasoftware.jasdb.core.security.UserSessionImpl;
import com.oberasoftware.jasdb.core.utils.StringUtils;
import com.oberasoftware.jasdb.api.security.SessionManager;
import com.oberasoftware.jasdb.api.security.UserSession;
import com.oberasoftware.jasdb.acl.SecureUserSession;
import com.oberasoftware.jasdb.rest.service.RestService;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Optional;

/**
 * @author Renze de Vries
 */
@Component
public class OAuthTokenFilter implements Filter {
    private static final Logger LOG = LoggerFactory.getLogger(OAuthTokenFilter.class);

    private static final String GRANT_INVALID = "{\"grant\":\"invalid\",\"message\":\"%s\"}";
    private static final int UNAUTHORIZED_CODE = 401;

    private final SessionManager sessionManager;
    private final RestService restService;

    public OAuthTokenFilter(Optional<SessionManager> sessionManager, RestService restService) {
        this.sessionManager = sessionManager.orElse(null);
        if (restService.isOauthEnabled() && this.sessionManager == null) {
            throw new IllegalStateException("REST authentication requires a session manager");
        }
        this.restService = restService;
    }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain) throws IOException, ServletException {
        HttpServletRequest httpRequest = (HttpServletRequest) request;
        HttpServletResponse httpResponse = (HttpServletResponse) response;
        if (!restService.isOauthEnabled() || (httpRequest.getContextPath() + "/token").equals(httpRequest.getRequestURI())) {
            chain.doFilter(request, response);
            return;
        }

        String token = httpRequest.getHeader("oauth_token");
        String sessionId = httpRequest.getHeader("sessionid");
        if (!httpRequest.isSecure() || StringUtils.stringEmpty(token) || StringUtils.stringEmpty(sessionId)) {
            handleErrorResponse(httpResponse, UNAUTHORIZED_CODE, "No token");
            return;
        }
        UserSession session;
        try {
            session = sessionManager.getSession(sessionId);
        } catch (JasDBStorageException e) {
            LOG.error("Unable to load session", e);
            handleErrorResponse(httpResponse, 500, "Unknown error");
            return;
        }
        if (!(session instanceof SecureUserSession stored) || !stored.matchesToken(token)) {
            handleErrorResponse(httpResponse, UNAUTHORIZED_CODE, "Invalid token");
            return;
        }

        httpRequest.setAttribute("session", new UserSessionImpl(sessionId, token, session.getEncryptedContentKey(), session.getUser()));
        chain.doFilter(request, response);
    }

    private void handleErrorResponse(HttpServletResponse response, int code, String message) throws IOException {
        response.setStatus(code);
        response.setContentType("application/json");
        response.getWriter().print(String.format(GRANT_INVALID, message));
    }
}
