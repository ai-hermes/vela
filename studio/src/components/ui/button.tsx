import * as React from 'react';
import { Slot } from '@radix-ui/react-slot';
import { cva, type VariantProps } from 'class-variance-authority';
import { cn } from '@/lib/utils';

const buttonVariants = cva(
  'inline-flex items-center justify-center gap-2 whitespace-nowrap text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:pointer-events-none disabled:opacity-50',
  {
    variants: {
      variant: {
        default: 'bg-primary text-primary-foreground hover:bg-[#3765d3]',
        dark: 'bg-[#212326] text-white hover:bg-[#2e3034]',
        secondary: 'bg-secondary text-secondary-foreground hover:bg-[#e3e5eb]',
        outline: 'border border-[#dde2e9] bg-background text-[#737a87] hover:bg-[#f6f8fa]',
        ghost: 'text-[#42464e] hover:bg-[#f1f3f5]',
        destructive: 'bg-destructive text-destructive-foreground hover:bg-[#bd1f25]',
      },
      size: {
        default: 'h-9 rounded-[12px] px-4',
        pill: 'h-8 rounded-[12px] px-3 text-[14px] leading-[22px]',
        lg: 'h-10 rounded-[12px] px-6',
        icon: 'h-8 w-8 rounded-[12px]',
      },
    },
    defaultVariants: {
      variant: 'default',
      size: 'default',
    },
  },
);

export interface ButtonProps
  extends React.ButtonHTMLAttributes<HTMLButtonElement>,
    VariantProps<typeof buttonVariants> {
  asChild?: boolean;
}

export const Button = React.forwardRef<HTMLButtonElement, ButtonProps>(
  ({ className, variant, size, asChild = false, ...props }, ref) => {
    const Comp = asChild ? Slot : 'button';
    return (
      <Comp ref={ref} className={cn(buttonVariants({ variant, size }), className)} {...props} />
    );
  },
);
Button.displayName = 'Button';

export { buttonVariants };
