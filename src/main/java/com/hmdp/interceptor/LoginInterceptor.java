package com.hmdp.interceptor;

import com.hmdp.annotation.AdminOnly;
import com.hmdp.controller.ShopController;
import com.hmdp.controller.ShopTypeController;
import com.hmdp.controller.VoucherController;
import com.hmdp.utils.UserHolder;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Set;

@RequiredArgsConstructor
public class LoginInterceptor implements HandlerInterceptor {
    private final Set<Long> adminIds;

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (!(handler instanceof HandlerMethod method)) {
            return true;
        }
        boolean adminOnly = method.hasMethodAnnotation(AdminOnly.class);
        if (!adminOnly && method.hasMethodAnnotation(org.springframework.web.bind.annotation.GetMapping.class)
                && (method.getBeanType() == ShopController.class || method.getBeanType() == ShopTypeController.class
                || method.getBeanType() == VoucherController.class)) {
            return true;
        }
        if (UserHolder.getUser() == null) {
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            return false;
        }
        if (adminOnly && !adminIds.contains(UserHolder.getUser().getId())) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            return false;
        }
        return true;
    }
}
