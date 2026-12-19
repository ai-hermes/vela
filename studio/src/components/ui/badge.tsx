import * as React from 'react';
import { cva, type VariantProps } from 'class-variance-authority';
import { cn } from '@/lib/utils';

const badgeVariants = cva('inline-flex items-center gap-1 rounded-[6px] text-[12px] leading-[18px]', {
  variants: {
    variant: {
      default: 'bg-[#f1f3f5] px-1.5 text-[#42464e]',
      brand: 'bg-[#e5ecff] px-1.5 text-[#2563eb]',
      new: 'bg-[#e8fff0] px-1 text-[#046c3c]',
      outline: 'border border-[#dde2e9] px-1.5 text-[#5f6672]',
    },
  },
  defaultVariants: { variant: 'default' },
});

export interface BadgeProps
  extends React.HTMLAttributes<HTMLSpanElement>,
    VariantProps<typeof badgeVariants> {}

export function Badge({ className, variant, ...props }: BadgeProps) {
  return <span className={cn(badgeVariants({ variant }), className)} {...props} />;
}
